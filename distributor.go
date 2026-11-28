// Package distributor 实现一个不连接任何真实集群的多集群副本分配器。
//
// 分配器只做两件事：
//   - 根据总副本数与成员集群的权重/最小值/最大值，计算理想分配；
//   - 从当前分配出发做增量迁移，应对健康变化、总数变化与成员变化。
//
// 所有时间都由注入的 Clock 提供，代码内部不调用 time.Now、不使用 sleep。
package distributor

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// 迁移原因。取值固定，日志与迁移清单统一使用这些常量。
const (
	// ReasonGraceExpired 可疑状态持续满宽限期，集群被判失效，副本清零。
	ReasonGraceExpired = "宽限期届满"
	// ReasonScaleIn 总数过多，按规则逐副本缩减。
	ReasonScaleIn = "缩减"
	// ReasonScaleOut 总数不足、补最小值或补失效缺口，逐副本扩容。
	ReasonScaleOut = "扩容"
	// ReasonCap 集群当前副本超过最大值，被削到最大值。
	ReasonCap = "封顶"
	// ReasonMemberRemoved 集群被移出成员列表，立即失效，不经过宽限期。
	ReasonMemberRemoved = "成员移除"
)

// 哨兵错误，调用方可用 errors.Is 判定。
var (
	// ErrUnsatisfiable 健康集群的最小值之和无法被总副本数满足。
	ErrUnsatisfiable = errors.New("无法满足：健康集群的最小副本数之和超过总副本数")
	// ErrInvalidInput 入参非法（重名、负权重、最小值大于最大值等）。
	ErrInvalidInput = errors.New("非法输入")
)

// Member 描述一个成员集群的静态配置。
//
// Credential 仅供外部连接真实集群时使用：分配器从不读取它，
// 也保证它不会出现在日志、错误文本与状态文件中。
//
// 注意 Max 的零值语义：只有负数（通常用 -1）表示不限；Max == 0 是
// 合法的硬上限“0 个副本”，不会被当成不限。构造 Member 时若不设上限
// 必须显式写 Max: -1，否则该集群会被立即封顶。
type Member struct {
	Name       string
	Weight     int    // 非负整数；权重为 0 的集群只拿最小值
	Min        int    // 最小副本数，非负
	Max        int    // 最大副本数；负数表示不限，0 表示上限为 0
	Credential string // 仅连接用，分配器内部不持久化、不记录
}

// Health 是一次集群健康报告。
type Health struct {
	Name    string
	Healthy bool
}

// Migration 是一条迁移清单条目，也是一条日志的内容。
// Delta 为正数表示新建副本，负数表示删除副本。
// 失效集群的负数项只作记录，不代表一定能在真实集群上执行。
type Migration struct {
	Cluster string
	Delta   int
	Reason  string
}

// Result 是一次 Reconcile 的结果。
type Result struct {
	// Assignment 是调用结束后每个成员集群的副本数，含副本数为 0 的集群。
	Assignment map[string]int
	// Unplaced 是所有未封顶集群都满了之后仍放不下的副本数。
	Unplaced int
	// Migrations 是本次调用产生的迁移清单，按集群名排序；无迁移时为空切片。
	Migrations []Migration
}

// memberConf 是分配器内部使用的配置视图，刻意不含 Credential。
type memberConf struct {
	name   string
	weight int
	min    int
	max    int // -1 表示不限
}

// state 是分配器的全部可持久化状态，同样不含任何凭据。
type state struct {
	// Assignment 为每个出现过的集群记录当前副本数。
	Assignment map[string]int
	// UnhealthySince 记录每个处于可疑/失效状态集群的开始不健康时刻。
	// 失效后该时刻仍保留：重启不重置宽限期，恢复健康时才删除。
	UnhealthySince map[string]time.Time
	// Unplaced 是当前仍未放置的副本数。
	Unplaced int
}

func freshState() state {
	return state{
		Assignment:     map[string]int{},
		UnhealthySince: map[string]time.Time{},
	}
}

func (s state) clone() state {
	cp := state{
		Assignment:     make(map[string]int, len(s.Assignment)),
		UnhealthySince: make(map[string]time.Time, len(s.UnhealthySince)),
		Unplaced:       s.Unplaced,
	}
	for k, v := range s.Assignment {
		cp.Assignment[k] = v
	}
	for k, v := range s.UnhealthySince {
		cp.UnhealthySince[k] = v
	}
	return cp
}

// Logger 记录迁移日志。实现方不得自行输出 Member.Credential，
// 收到的 Migration 里本来也不含凭据。
type Logger interface {
	Log(m Migration)
}

// Clock 是注入的时钟。
type Clock interface {
	Now() time.Time
}

// SystemClock 是 Clock 基于 time.Now 的实现，生产环境使用。
type SystemClock struct{}

// Now 返回当前墙钟时间。
func (SystemClock) Now() time.Time { return time.Now() }

// Distributor 是有状态的多集群副本分配器。
type Distributor struct {
	mu      sync.Mutex
	path    string
	grace   time.Duration
	clock   Clock
	logger  Logger
	state   state
	version int
}

// Option 用于构造 Distributor 的可选配置。
type Option func(*Distributor)

// WithLogger 指定迁移日志输出；为 nil 时使用写到标准错误的文本日志。
func WithLogger(l Logger) Option {
	return func(d *Distributor) { d.logger = l }
}

// New 创建分配器并从 statePath 恢复状态。
//
// 文件不存在时以空状态启动；文件被截断、格式无法识别或版本号高于当前
// 实现支持的版本时返回错误，不会用空状态覆盖原文件。gracePeriod 为
// 可疑状态的宽限期，必须大于 0。
func New(statePath string, gracePeriod time.Duration, clock Clock, opts ...Option) (*Distributor, error) {
	if gracePeriod <= 0 {
		return nil, fmt.Errorf("%w: 宽限期必须大于 0", ErrInvalidInput)
	}
	if clock == nil {
		return nil, fmt.Errorf("%w: 必须注入时钟", ErrInvalidInput)
	}
	st, err := loadState(statePath)
	if err != nil {
		return nil, err
	}
	d := &Distributor{
		path:    statePath,
		grace:   gracePeriod,
		clock:   clock,
		state:   st,
		version: currentStateVersion,
		logger:  NewTextLogger(nil),
	}
	for _, o := range opts {
		o(d)
	}
	if d.logger == nil {
		d.logger = NewTextLogger(nil)
	}
	return d, nil
}

// GracePeriod 返回当前配置的宽限期。
func (d *Distributor) GracePeriod() time.Duration { return d.grace }

// IdealAssignment 从零计算一次理想分配，不读取也不修改任何运行时状态。
//
// 返回值为各集群副本数与未放置数量。健康集群最小值之和超过 total 时
// 返回 ErrUnsatisfiable。
func IdealAssignment(total int, members []Member) (map[string]int, int, error) {
	if total < 0 {
		return nil, 0, fmt.Errorf("%w: 总副本数不能为负", ErrInvalidInput)
	}
	confs, err := buildConfs(members)
	if err != nil {
		return nil, 0, err
	}
	return idealAllocation(confs, total)
}

// Reconcile 依据给定时刻的成员配置与健康报告，对当前分配做一次增量调整。
//
// 调整失败（如 ErrUnsatisfiable）时当前分配与宽限期计时与调用前完全一致，
// 不会写状态文件、不会写日志。同一时刻同一输入重复调用结果相同，且不产生
// 新的迁移。未提供健康报告的成员按不健康处理。
func (d *Distributor) Reconcile(total int, members []Member, reports []Health) (Result, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if total < 0 {
		return Result{}, fmt.Errorf("%w: 总副本数不能为负", ErrInvalidInput)
	}
	confs, err := buildConfs(members)
	if err != nil {
		return Result{}, err
	}
	healthy, err := buildHealth(reports, confs)
	if err != nil {
		return Result{}, err
	}

	snapshot := d.state.clone()

	work, migrations, err := d.plan(snapshot.clone(), total, confs, healthy)
	if err != nil {
		// plan 只操作快照副本，这里显式保持原状态不动。
		d.state = snapshot
		return Result{}, err
	}

	changed := !statesEqual(snapshot, work)
	for _, m := range migrations {
		d.logger.Log(m)
	}
	d.state = work
	if changed {
		if err := saveState(d.path, work, d.version); err != nil {
			// 持久化失败：回滚内存状态，保证内存与磁盘一致。
			d.state = snapshot
			return Result{}, err
		}
	}
	return Result{
		Assignment: copyIntMap(work.Assignment),
		Unplaced:   work.Unplaced,
		Migrations: migrations,
	}, nil
}

// plan 是纯函数式的调整过程：输入状态副本，输出新状态与迁移清单，
// 不修改任何入参之外的全局内容，失败时返回错误且不产生部分提交。
func (d *Distributor) plan(
	work state,
	total int,
	confs []memberConf,
	healthyReport map[string]bool,
) (state, []Migration, error) {
	// 所有时刻都取自注入的时钟。
	now := d.clock.Now()
	confByName := make(map[string]memberConf, len(confs))
	for _, c := range confs {
		confByName[c.name] = c
	}

	migs := map[string]*Migration{}
	addMig := func(name string, delta int, reason string) {
		if delta == 0 {
			return
		}
		if m, ok := migs[name]; ok {
			if m.Reason != reason {
				// 单个集群在一次调用中只会单调增减，理由必然一致。
				m.Reason = reason
			}
			m.Delta += delta
			return
		}
		migs[name] = &Migration{Cluster: name, Delta: delta, Reason: reason}
	}

	// 1) 移出成员列表的集群立即失效，不经过宽限期。
	oldNames := sortedKeys(work.Assignment)
	for _, name := range oldNames {
		if _, ok := confByName[name]; ok {
			continue
		}
		if cur := work.Assignment[name]; cur != 0 {
			addMig(name, -cur, ReasonMemberRemoved)
		}
		delete(work.Assignment, name)
		delete(work.UnhealthySince, name)
	}

	// 2) 处理健康报告，维护宽限期计时。
	for _, c := range confs {
		if _, ok := work.Assignment[c.name]; !ok {
			work.Assignment[c.name] = 0
		}
		if healthyReport[c.name] {
			// 可疑期间收到健康报告：清除计时；失效后恢复同样只是恢复资格。
			delete(work.UnhealthySince, c.name)
		} else if _, ok := work.UnhealthySince[c.name]; !ok {
			// 新的不健康时刻；已经在计时的集群不重置。
			work.UnhealthySince[c.name] = now
		}
	}

	// 3) 分类：健康 / 可疑（计时未满宽限期）/ 失效（满宽限期，含等于）。
	var healthy, suspicious []string
	suspHeld := 0
	for _, c := range confs {
		since, marked := work.UnhealthySince[c.name]
		if !marked {
			healthy = append(healthy, c.name)
			continue
		}
		if now.Sub(since) >= d.grace {
			cur := work.Assignment[c.name]
			if cur != 0 {
				addMig(c.name, -cur, ReasonGraceExpired)
				work.Assignment[c.name] = 0
			}
			// 时刻保留：重启不重置，恢复健康才删除。
			continue
		}
		suspicious = append(suspicious, c.name)
		suspHeld += work.Assignment[c.name]
	}

	// 4) 最小值可行性检查（题面规则：健康集群最小值之和超过总副本数即失败）。
	// 可疑集群冻结持有的副本不在健康集群的可用预算内，由第 6 步的补最小值
	// 守卫兜底；两种情况下返回的都是 ErrUnsatisfiable。
	minSum := 0
	for _, name := range healthy {
		minSum += confByName[name].min
	}
	if minSum > total {
		return state{}, nil, ErrUnsatisfiable
	}

	// 5) 健康集群先削顶：超出最大值的削到最大值。可疑集群冻结，不动。
	healthySum := 0
	for _, name := range healthy {
		c := confByName[name]
		cur := work.Assignment[name]
		if c.max >= 0 && cur > c.max {
			addMig(name, c.max-cur, ReasonCap)
			cur = c.max
			work.Assignment[name] = cur
		}
		healthySum += cur
	}

	// 目标预算是期望总数减去可疑集群冻结持有的副本；失效集群已清零，
	// 其原持有的副本自然成为健康集群需要补上的缺口。
	target := total - suspHeld

	// 6) 补足健康集群的最小值。
	for _, name := range healthy {
		c := confByName[name]
		cur := work.Assignment[name]
		if cur >= c.min {
			continue
		}
		need := c.min - cur
		if healthySum+need > target {
			return state{}, nil, ErrUnsatisfiable
		}
		work.Assignment[name] = cur + need
		healthySum += need
		addMig(name, need, ReasonScaleOut)
	}

	// 7) 理想值只用于决定差额顺序；当前分配不向它对齐，只做逐副本增减。
	healthyConfs := make([]memberConf, 0, len(healthy))
	for _, name := range healthy {
		healthyConfs = append(healthyConfs, confByName[name])
	}
	ideal, _, err := idealAllocation(healthyConfs, target)
	if err != nil {
		return state{}, nil, err
	}

	// 8a) 总数不足：每次给“理想值-当前值”最大的未封顶健康集群加一个，
	//     差额相同名称字典序靠前者先得。
	for healthySum < target {
		best := ""
		bestDiff := 0
		for _, name := range healthy {
			c := confByName[name]
			cur := work.Assignment[name]
			if c.max >= 0 && cur >= c.max {
				continue
			}
			diff := ideal[name] - cur
			if best == "" || diff > bestDiff || (diff == bestDiff && name < best) {
				best, bestDiff = name, diff
			}
		}
		if best == "" {
			break // 全部封顶，剩余保留为未放置数量
		}
		work.Assignment[best]++
		healthySum++
		addMig(best, 1, ReasonScaleOut)
	}

	// 8b) 总数过多：每次从“当前值-理想值”最大的健康集群减一个，
	//     不得低于最小值，差额相同名称靠后者先得。缩减不会给任何集群加副本。
	for healthySum > target {
		best := ""
		bestDiff := 0
		for _, name := range healthy {
			c := confByName[name]
			cur := work.Assignment[name]
			if cur <= c.min {
				continue
			}
			diff := cur - ideal[name]
			if best == "" || diff > bestDiff || (diff == bestDiff && name > best) {
				best, bestDiff = name, diff
			}
		}
		if best == "" {
			// 全部卡在最小值仍超出：说明最小值约束与总数矛盾，理应已被前置检查拦截。
			return state{}, nil, ErrUnsatisfiable
		}
		work.Assignment[best]--
		healthySum--
		addMig(best, -1, ReasonScaleIn)
	}

	work.Unplaced = target - healthySum
	if work.Unplaced < 0 {
		work.Unplaced = 0
	}

	out := make([]Migration, 0, len(migs))
	for _, name := range sortedMigKeys(migs) {
		m := migs[name]
		if m.Delta != 0 {
			out = append(out, *m)
		}
	}
	return work, out, nil
}

// idealAllocation 计算理想分配。
//
// 先给每个集群最小值，剩余副本在未封顶且权重大于 0 的集群间按权重比例
// 分配；比例份额超过最大值的集群封顶，多出的部分重新分给其余集群，迭代
// 直到没有集群超限。取整使用最大余数法，小数部分相同按名称字典序。
// 返回 (分配, 未放置数量, 错误)。
func idealAllocation(confs []memberConf, total int) (map[string]int, int, error) {
	out := make(map[string]int, len(confs))
	capped := make([]bool, len(confs))
	rem := total

	for _, c := range confs {
		if c.min > rem {
			return nil, 0, ErrUnsatisfiable
		}
		out[c.name] = c.min
		rem -= c.min
	}

	for {
		weightSum := 0
		for i, c := range confs {
			if !capped[i] && c.weight > 0 {
				weightSum += c.weight
			}
		}
		if weightSum == 0 {
			// 权重为 0 的集群只拿最小值；没有可分配对象时剩余即未放置。
			return out, rem, nil
		}

		// 严格超限才封顶：份额恰好等于上限的集群留在最大余数阶段处理。
		var toCap []int
		for i, c := range confs {
			if capped[i] || c.weight == 0 || c.max < 0 {
				continue
			}
			// 检测口径：份额是对“扣除最小值后的剩余 rem”按权重切分，
			// 故与 max-min（最小值之上的可用空间）比较；这是判定式，
			// 与下面真正发放时用的 max-out[name]（实际剩余空间）职责不同。
			capRoom := c.max - c.min
			// rem*weight/weightSum > capRoom，全部用整数比较避免浮点误差。
			if rem*c.weight > capRoom*weightSum {
				toCap = append(toCap, i)
			}
		}

		if len(toCap) == 0 {
			return largestRemainder(confs, capped, out, rem, weightSum)
		}

		for _, i := range toCap {
			c := confs[i]
			room := c.max - out[c.name]
			if room > rem {
				return nil, 0, ErrUnsatisfiable
			}
			rem -= room
			out[c.name] = c.max
			capped[i] = true
		}
	}
}

// largestRemainder 执行最大余数法取整。
func largestRemainder(
	confs []memberConf,
	capped []bool,
	out map[string]int,
	rem, weightSum int,
) (map[string]int, int, error) {
	type frac struct {
		idx int
		num int // 余数分子，分母统一为 weightSum
	}
	items := make([]frac, 0, len(confs))
	used := 0
	for i, c := range confs {
		if capped[i] || c.weight == 0 {
			continue
		}
		num := rem * c.weight
		fl, rn := num/weightSum, num%weightSum
		out[c.name] += fl
		used += fl
		items = append(items, frac{i, rn})
	}
	left := rem - used
	sort.Slice(items, func(a, b int) bool {
		if items[a].num != items[b].num {
			return items[a].num > items[b].num
		}
		return confs[items[a].idx].name < confs[items[b].idx].name
	})
	for _, it := range items {
		if left == 0 {
			break
		}
		c := confs[it.idx]
		if c.max >= 0 && out[c.name] >= c.max {
			continue // 已到上限的集群不参与余数分配，名额顺延
		}
		out[c.name]++
		left--
	}
	return out, left, nil
}

func buildConfs(members []Member) ([]memberConf, error) {
	seen := map[string]struct{}{}
	confs := make([]memberConf, 0, len(members))
	for _, m := range members {
		if m.Name == "" {
			return nil, fmt.Errorf("%w: 集群名称不能为空", ErrInvalidInput)
		}
		if _, ok := seen[m.Name]; ok {
			return nil, fmt.Errorf("%w: 集群名称重复: %s", ErrInvalidInput, m.Name)
		}
		seen[m.Name] = struct{}{}
		if m.Weight < 0 {
			return nil, fmt.Errorf("%w: 集群 %s 权重不能为负", ErrInvalidInput, m.Name)
		}
		if m.Min < 0 {
			return nil, fmt.Errorf("%w: 集群 %s 最小副本数不能为负", ErrInvalidInput, m.Name)
		}
		if m.Max >= 0 && m.Max < m.Min {
			return nil, fmt.Errorf("%w: 集群 %s 最大副本数小于最小副本数", ErrInvalidInput, m.Name)
		}
		// 刻意不拷贝 Credential。
		confs = append(confs, memberConf{name: m.Name, weight: m.Weight, min: m.Min, max: m.Max})
	}
	sort.Slice(confs, func(i, j int) bool { return confs[i].name < confs[j].name })
	return confs, nil
}

func buildHealth(reports []Health, confs []memberConf) (map[string]bool, error) {
	healthy := make(map[string]bool, len(confs))
	seen := map[string]struct{}{}
	for _, r := range reports {
		if _, ok := seen[r.Name]; ok {
			return nil, fmt.Errorf("%w: 集群 %s 的健康报告重复", ErrInvalidInput, r.Name)
		}
		seen[r.Name] = struct{}{}
		healthy[r.Name] = r.Healthy
	}
	for _, c := range confs {
		if _, ok := healthy[c.name]; !ok {
			// 缺少报告按不健康处理，进入可疑状态而不是直接判失效。
			healthy[c.name] = false
		}
	}
	return healthy, nil
}

func copyIntMap(in map[string]int) map[string]int {
	out := make(map[string]int, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func sortedKeys(m map[string]int) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sortedMigKeys(m map[string]*Migration) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func statesEqual(a, b state) bool {
	if a.Unplaced != b.Unplaced || len(a.Assignment) != len(b.Assignment) ||
		len(a.UnhealthySince) != len(b.UnhealthySince) {
		return false
	}
	for k, v := range a.Assignment {
		if b.Assignment[k] != v {
			return false
		}
	}
	for k, v := range a.UnhealthySince {
		t, ok := b.UnhealthySince[k]
		if !ok || !t.Equal(v) {
			return false
		}
	}
	return true
}
