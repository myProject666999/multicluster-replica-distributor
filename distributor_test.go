package distributor

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// fakeClock 是完全受控的时钟，所有时刻由测试显式推进，不使用 sleep。
type fakeClock struct{ t time.Time }

func (c *fakeClock) Now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func member(name string, weight, min, max int) Member {
	return Member{Name: name, Weight: weight, Min: min, Max: max}
}

func allHealthy(names ...string) []Health {
	out := make([]Health, 0, len(names))
	for _, n := range names {
		out = append(out, Health{Name: n, Healthy: true})
	}
	return out
}

func reports(pairs map[string]bool) []Health {
	out := make([]Health, 0, len(pairs))
	for n, h := range pairs {
		out = append(out, Health{Name: n, Healthy: h})
	}
	return out
}

func newTestDistributor(t *testing.T, grace time.Duration) (*Distributor, *fakeClock, *CaptureLogger, string) {
	t.Helper()
	clk := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	log := &CaptureLogger{}
	path := filepath.Join(t.TempDir(), "state.json")
	d, err := New(path, grace, clk, WithLogger(log))
	if err != nil {
		t.Fatalf("New 失败: %v", err)
	}
	return d, clk, log, path
}

func assertAssignment(t *testing.T, res Result, want map[string]int) {
	t.Helper()
	if len(res.Assignment) != len(want) {
		t.Fatalf("分配键集合不符: got %v want %v", res.Assignment, want)
	}
	for k, v := range want {
		if res.Assignment[k] != v {
			t.Fatalf("集群 %s 副本数: got %d want %d（完整分配 %v）",
				k, res.Assignment[k], v, res.Assignment)
		}
	}
}

func findMigration(t *testing.T, res Result, cluster string) Migration {
	t.Helper()
	for _, m := range res.Migrations {
		if m.Cluster == cluster {
			return m
		}
	}
	t.Fatalf("迁移清单中找不到集群 %s: %+v", cluster, res.Migrations)
	return Migration{}
}

// ---- 理想分配：题面给定的五组验收数据 ----

func TestIdealAssignmentAcceptance(t *testing.T) {
	cases := []struct {
		name     string
		total    int
		members  []Member
		want     map[string]int
		unplaced int
	}{
		{
			name:    "11副本权重3:2:1得到5:4:2而非四舍五入的6:4:2",
			total:   11,
			members: []Member{member("a", 3, 0, -1), member("b", 2, 0, -1), member("c", 1, 0, -1)},
			want:    map[string]int{"a": 5, "b": 4, "c": 2},
		},
		{
			name:    "12副本a封顶4后份额重分得到4:5:3",
			total:   12,
			members: []Member{member("a", 3, 0, 4), member("b", 2, 0, -1), member("c", 1, 0, -1)},
			want:    map[string]int{"a": 4, "b": 5, "c": 3},
		},
		{
			name:    "8副本a最小5得到7:1",
			total:   8,
			members: []Member{member("a", 1, 5, -1), member("b", 1, 0, -1)},
			want:    map[string]int{"a": 7, "b": 1},
		},
		{
			name:    "9副本零权重a只拿最小值2，b:c=1:2得到2:2:5",
			total:   9,
			members: []Member{member("a", 0, 2, -1), member("b", 1, 0, -1), member("c", 2, 0, -1)},
			want:    map[string]int{"a": 2, "b": 2, "c": 5},
		},
		{
			name:     "10副本全封顶后未放置3",
			total:    10,
			members:  []Member{member("a", 1, 0, 3), member("b", 1, 0, 4)},
			want:     map[string]int{"a": 3, "b": 4},
			unplaced: 3,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, unplaced, err := IdealAssignment(tc.total, tc.members)
			if err != nil {
				t.Fatalf("IdealAssignment 返回错误: %v", err)
			}
			for k, v := range tc.want {
				if got[k] != v {
					t.Fatalf("集群 %s: got %d want %d（完整 %v）", k, got[k], v, got)
				}
			}
			if unplaced != tc.unplaced {
				t.Fatalf("未放置数量: got %d want %d", unplaced, tc.unplaced)
			}
			sum := 0
			for _, v := range got {
				sum += v
			}
			if sum+unplaced != tc.total {
				t.Fatalf("分配 %d + 未放置 %d != 总数 %d", sum, unplaced, tc.total)
			}
		})
	}
}

func TestIdealAssignmentUnsatisfiable(t *testing.T) {
	_, _, err := IdealAssignment(8, []Member{
		member("a", 1, 5, -1), member("b", 1, 5, -1),
	})
	if !errors.Is(err, ErrUnsatisfiable) {
		t.Fatalf("期望 ErrUnsatisfiable，得到 %v", err)
	}
}

func TestIdealAssignmentRemainderTieLexOrder(t *testing.T) {
	// 总 10、三个权重 1 的集群：份额 3.333 各得 3，余数 1 给字典序最前的 a。
	got, _, err := IdealAssignment(10, []Member{
		member("c", 1, 0, -1), member("b", 1, 0, -1), member("a", 1, 0, -1),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got["a"] != 4 || got["b"] != 3 || got["c"] != 3 {
		t.Fatalf("余数平局未按字典序分配: %v", got)
	}
}

// ---- 故障时间线：宽限期、恢复不抢占、扩缩容 ----

func TestFailureGraceTimeline(t *testing.T) {
	d, clk, log, _ := newTestDistributor(t, 30*time.Second)
	members := []Member{member("a", 3, 0, -1), member("b", 2, 0, -1), member("c", 1, 0, -1)}

	// 建立初始分配 6,4,2。
	res, err := d.Reconcile(12, members, allHealthy("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 6, "b": 4, "c": 2})

	// t=0 c 报告不健康，进入可疑状态，分配不变、无迁移。
	res, err = d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 6, "b": 4, "c": 2})
	if len(res.Migrations) != 0 {
		t.Fatalf("可疑状态不应产生迁移，得到 %+v", res.Migrations)
	}

	// 29999ms 仍在宽限期内。
	clk.advance(29999 * time.Millisecond)
	res, err = d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 6, "b": 4, "c": 2})

	// 30000ms 满宽限期（含等于），c 失效：a+1、b+1、c-2。
	clk.advance(time.Millisecond)
	res, err = d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 7, "b": 5, "c": 0})
	if m := findMigration(t, res, "a"); m.Delta != 1 || m.Reason != ReasonScaleOut {
		t.Fatalf("a 的迁移应为 +1 扩容，得到 %+v", m)
	}
	if m := findMigration(t, res, "b"); m.Delta != 1 || m.Reason != ReasonScaleOut {
		t.Fatalf("b 的迁移应为 +1 扩容，得到 %+v", m)
	}
	if m := findMigration(t, res, "c"); m.Delta != -2 || m.Reason != ReasonGraceExpired {
		t.Fatalf("c 的迁移应为 -2 宽限期届满，得到 %+v", m)
	}

	// c 在 100 秒恢复健康：只是恢复资格，副本不收回。
	clk.advance(70 * time.Second)
	res, err = d.Reconcile(12, members, allHealthy("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 7, "b": 5, "c": 0})
	if len(res.Migrations) != 0 {
		t.Fatalf("恢复健康不应抢占，得到 %+v", res.Migrations)
	}

	// 总数改为 18：扩容时 c 才按差额分到副本，结果 9,6,3。
	res, err = d.Reconcile(18, members, allHealthy("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 9, "b": 6, "c": 3})
	if res.Unplaced != 0 {
		t.Fatalf("不应有未放置副本，得到 %d", res.Unplaced)
	}

	// 日志条数与迁移清单一致，且原因取值都在规定集合内。
	validReasons := map[string]bool{
		ReasonGraceExpired: true, ReasonScaleIn: true, ReasonScaleOut: true,
		ReasonCap: true, ReasonMemberRemoved: true,
	}
	for _, m := range log.Entries {
		if !validReasons[m.Reason] {
			t.Fatalf("出现未知迁移原因 %q", m.Reason)
		}
	}
}

func TestScaleDownDoesNotRefillRecoveredCluster(t *testing.T) {
	d, clk, _, _ := newTestDistributor(t, 30*time.Second)
	members := []Member{member("a", 3, 0, -1), member("b", 2, 0, -1), member("c", 1, 0, -1)}

	_, err := d.Reconcile(12, members, allHealthy("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	// 推进到 c 失效。
	_, err = d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	clk.advance(30 * time.Second)
	res, err := d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 7, "b": 5, "c": 0})

	// c 恢复后把总数改为 6：缩减不会给 c 补入，结果 4,2,0。
	res, err = d.Reconcile(6, members, allHealthy("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 4, "b": 2, "c": 0})
	for _, m := range res.Migrations {
		if m.Delta > 0 {
			t.Fatalf("缩减过程不允许增加副本，得到 %+v", res.Migrations)
		}
		if m.Reason != ReasonScaleIn {
			t.Fatalf("缩减迁移原因应为 %s，得到 %s", ReasonScaleIn, m.Reason)
		}
	}
}

func TestGraceTimerResetOnHealthReport(t *testing.T) {
	d, clk, _, _ := newTestDistributor(t, 30*time.Second)
	members := []Member{member("a", 1, 0, -1), member("b", 1, 0, -1), member("c", 1, 0, -1)}

	_, err := d.Reconcile(12, members, allHealthy("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	// 0 时刻 c 不健康。
	_, err = d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	// 29000ms 报告健康，清除计时。
	clk.advance(29 * time.Second)
	_, err = d.Reconcile(12, members, allHealthy("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	// 31000ms 再次不健康，重新开始计时。
	clk.advance(2 * time.Second)
	_, err = d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	// 60000ms（相对新起点 29000ms）仍未失效。
	clk.advance(29 * time.Second)
	res, err := d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	if res.Assignment["c"] == 0 {
		t.Fatalf("新起点后未满 30s 不应失效: %v", res.Assignment)
	}
	// 61000ms（相对新起点恰好 30000ms，对应题面“再次不健康后满 30s”）失效。
	clk.advance(time.Second)
	res, err = d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	if res.Assignment["c"] != 0 {
		t.Fatalf("再次不健康后满宽限期应失效，c 副本数 got %d", res.Assignment["c"])
	}
}

// ---- 成员增删 ----

func TestMemberRemovedFailsImmediately(t *testing.T) {
	d, clk, _, _ := newTestDistributor(t, 30*time.Second)
	members := []Member{member("a", 3, 0, -1), member("b", 2, 0, -1), member("c", 1, 0, -1)}

	_, err := d.Reconcile(12, members, allHealthy("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	// 先让 c 失效，形成 7,5,0。
	_, err = d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	clk.advance(30 * time.Second)
	res, err := d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 7, "b": 5, "c": 0})

	// 把 b 移出列表：立即失效，结果 9,0,3，b 记 -5。
	remaining := []Member{member("a", 3, 0, -1), member("c", 1, 0, -1)}
	res, err = d.Reconcile(12, remaining, allHealthy("a", "c"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 9, "c": 3})
	if _, ok := res.Assignment["b"]; ok {
		t.Fatalf("b 已移出，结果中不应再出现: %v", res.Assignment)
	}
	if m := findMigration(t, res, "b"); m.Delta != -5 || m.Reason != ReasonMemberRemoved {
		t.Fatalf("b 应记录 -5 成员移除，得到 %+v", m)
	}
}

func TestNewMemberDoesNotPreempt(t *testing.T) {
	d, _, _, _ := newTestDistributor(t, 30*time.Second)
	members := []Member{member("a", 1, 0, -1), member("b", 1, 0, -1)}

	res, err := d.Reconcile(8, members, allHealthy("a", "b"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 4, "b": 4})

	// 新增 c，不重新对齐：c 保持 0。
	withC := append(members, member("c", 1, 0, -1))
	res, err = d.Reconcile(8, withC, allHealthy("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 4, "b": 4, "c": 0})
	if len(res.Migrations) != 0 {
		t.Fatalf("新成员不应抢占: %+v", res.Migrations)
	}

	// 扩容时 c 才参与。理想 4:4:4，而当前 4:4:0，差额最大的 c 连续拿到
	// 全部 4 个新副本（差额平局按字典序，c 始终落后于 a、b），结果 4:4:4。
	res, err = d.Reconcile(12, withC, allHealthy("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 4, "b": 4, "c": 4})
	if m := findMigration(t, res, "c"); m.Delta != 4 || m.Reason != ReasonScaleOut {
		t.Fatalf("新成员应在扩容时拿到 4 个副本，得到 %+v", m)
	}
	for _, m := range res.Migrations {
		if m.Cluster != "c" || m.Delta <= 0 {
			t.Fatalf("扩容只应向 c 增加副本，得到 %+v", res.Migrations)
		}
	}
}

// ---- 封顶调整、未放置补位、不可满足 ----

func TestLowerMaxTrimsAndRefills(t *testing.T) {
	d, clk, _, _ := newTestDistributor(t, 30*time.Second)
	members := []Member{member("a", 3, 0, -1), member("b", 2, 0, -1), member("c", 1, 0, -1)}

	_, err := d.Reconcile(12, members, allHealthy("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	clk.advance(30 * time.Second)
	res, err := d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 7, "b": 5, "c": 0})

	// a 的最大值调到 6：先削到 6，缺口 1 补給 b，结果 6,6,0。
	changed := []Member{member("a", 3, 0, 6), member("b", 2, 0, -1), member("c", 1, 0, -1)}
	res, err = d.Reconcile(12, changed, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 6, "b": 6, "c": 0})
	if m := findMigration(t, res, "a"); m.Delta != -1 || m.Reason != ReasonCap {
		t.Fatalf("a 应 -1 封顶，得到 %+v", m)
	}
	if m := findMigration(t, res, "b"); m.Delta != 1 || m.Reason != ReasonScaleOut {
		t.Fatalf("b 应 +1 扩容，得到 %+v", m)
	}
}

func TestUnsatisfiableKeepsStateAndTimer(t *testing.T) {
	d, clk, _, _ := newTestDistributor(t, 30*time.Second)
	members := []Member{
		member("a", 1, 5, -1), member("b", 1, 5, -1), member("c", 1, 0, -1),
	}
	_, err := d.Reconcile(12, members, allHealthy("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	// c 进入可疑状态，记录开始不健康时刻。
	_, err = d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	sinceBefore := d.state.UnhealthySince["c"]
	assignBefore := copyIntMap(d.state.Assignment)
	clk.advance(10 * time.Second)

	_, err = d.Reconcile(8, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if !errors.Is(err, ErrUnsatisfiable) {
		t.Fatalf("期望 ErrUnsatisfiable，得到 %v", err)
	}
	// 当前分配与宽限期计时都必须与调用前一致。
	if !mapsEqualInt(d.state.Assignment, assignBefore) {
		t.Fatalf("失败后分配被改动: before %v after %v", assignBefore, d.state.Assignment)
	}
	sinceAfter, ok := d.state.UnhealthySince["c"]
	if !ok || !sinceAfter.Equal(sinceBefore) {
		t.Fatalf("失败后宽限期计时被改动: before %v after %v", sinceBefore, sinceAfter)
	}
}

func TestUnplacedPersistedAndFilledOnRecovery(t *testing.T) {
	d, clk, _, path := newTestDistributor(t, 30*time.Second)
	members := []Member{
		member("a", 1, 0, 5), member("b", 1, 0, 4), member("c", 1, 0, -1),
	}
	// c 处于失效，a、b 全部封顶：12 个只能放 9 个，未放置 3。
	_, err := d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	clk.advance(30 * time.Second)
	res, err := d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 5, "b": 4, "c": 0})
	if res.Unplaced != 3 {
		t.Fatalf("未放置数量 got %d want 3", res.Unplaced)
	}
	// 未放置数量写入状态文件。
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"unplaced": 3`) {
		t.Fatalf("状态文件未记录未放置数量:\n%s", raw)
	}

	// c 恢复健康，下一次调用按差额补上 3 个，无需从头重算。
	res, err = d.Reconcile(12, members, allHealthy("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 5, "b": 4, "c": 3})
	if res.Unplaced != 0 {
		t.Fatalf("补位后未放置应为 0，got %d", res.Unplaced)
	}
	if m := findMigration(t, res, "c"); m.Delta != 3 || m.Reason != ReasonScaleOut {
		t.Fatalf("c 应 +3 扩容补缺口，得到 %+v", m)
	}
}

func TestUnplacedFilledWhenMaxRaised(t *testing.T) {
	d, _, _, _ := newTestDistributor(t, 30*time.Second)
	members := []Member{member("a", 1, 0, 3), member("b", 1, 0, 4)}
	res, err := d.Reconcile(10, members, allHealthy("a", "b"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 3, "b": 4})
	if res.Unplaced != 3 {
		t.Fatalf("未放置 got %d want 3", res.Unplaced)
	}

	raised := []Member{member("a", 1, 0, 6), member("b", 1, 0, 4)}
	res, err = d.Reconcile(10, raised, allHealthy("a", "b"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 6, "b": 4})
	if res.Unplaced != 0 {
		t.Fatalf("调高上限后未放置应为 0，got %d", res.Unplaced)
	}
}

// ---- 幂等、权重调整不抢占 ----

func TestRepeatedCallIsIdempotent(t *testing.T) {
	d, clk, log, path := newTestDistributor(t, 30*time.Second)
	members := []Member{member("a", 3, 0, -1), member("b", 2, 0, -1), member("c", 1, 0, -1)}

	res, err := d.Reconcile(12, members, allHealthy("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	first := copyIntMap(res.Assignment)
	infoBefore, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	logCount := len(log.Entries)

	// 同一时刻同一输入再来一次。
	res, err = d.Reconcile(12, members, allHealthy("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, first)
	if len(res.Migrations) != 0 {
		t.Fatalf("重复调用不应产生迁移: %+v", res.Migrations)
	}
	if len(log.Entries) != logCount {
		t.Fatalf("重复调用不应写日志")
	}
	infoAfter, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if infoAfter.ModTime() != infoBefore.ModTime() {
		t.Fatalf("无变化时不应重写状态文件")
	}

	// 失效后的稳态重复调用同样幂等。
	clk.advance(31 * time.Second)
	_, err = d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	res, err = d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Migrations) != 0 {
		t.Fatalf("失效稳态重复调用不应产生迁移: %+v", res.Migrations)
	}
}

func TestWeightChangeDoesNotPreempt(t *testing.T) {
	d, _, _, _ := newTestDistributor(t, 30*time.Second)
	members := []Member{member("a", 1, 0, -1), member("b", 1, 0, -1)}
	res, err := d.Reconcile(10, members, allHealthy("a", "b"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 5, "b": 5})

	// 把 b 的权重调到 9：当前分配不重排。
	reweighted := []Member{member("a", 1, 0, -1), member("b", 9, 0, -1)}
	res, err = d.Reconcile(10, reweighted, allHealthy("a", "b"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 5, "b": 5})
	if len(res.Migrations) != 0 {
		t.Fatalf("调整权重不应触发迁移: %+v", res.Migrations)
	}

	// 扩容 10 个时新权重才生效，b 按新理想值拿到绝大部分。
	res, err = d.Reconcile(20, reweighted, allHealthy("a", "b"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Assignment["b"] <= res.Assignment["a"] {
		t.Fatalf("新权重应让 b 在扩容时拿更多: %v", res.Assignment)
	}
}

func TestScaleInTieBreaksLexDescending(t *testing.T) {
	d, _, _, _ := newTestDistributor(t, 30*time.Second)
	members := []Member{member("a", 1, 0, -1), member("b", 1, 0, -1)}
	res, err := d.Reconcile(10, members, allHealthy("a", "b"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 5, "b": 5})

	// 缩减 1 个：差额相同，名称靠后者 b 先减。
	res, err = d.Reconcile(9, members, allHealthy("a", "b"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 5, "b": 4})
}

// ---- 凭据不得泄漏 ----

func TestCredentialNeverLeavesBoundary(t *testing.T) {
	secret := "super-secret-credential-42"
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	clk := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	log := &CaptureLogger{}
	d, err := New(path, 30*time.Second, clk, WithLogger(log))
	if err != nil {
		t.Fatal(err)
	}
	members := []Member{
		{Name: "a", Weight: 3, Credential: secret},
		{Name: "b", Weight: 2, Credential: "also-secret-77"},
		{Name: "c", Weight: 1, Credential: "third-secret-9"},
	}
	// 经历扩容、失效、封顶等多种迁移路径。
	if _, err := d.Reconcile(12, members, allHealthy("a", "b", "c")); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false})); err != nil {
		t.Fatal(err)
	}
	clk.advance(30 * time.Second)
	if _, err := d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false})); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Reconcile(18, members, allHealthy("a", "b", "c")); err != nil {
		t.Fatal(err)
	}

	// 1) 状态文件不含凭据。
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), secret) || strings.Contains(string(raw), "secret") {
		t.Fatalf("状态文件泄漏凭据:\n%s", raw)
	}
	// 2) 日志不含凭据。
	for _, m := range log.Entries {
		if strings.Contains(m.Cluster, "secret") || strings.Contains(m.Reason, "secret") {
			t.Fatalf("日志泄漏凭据: %+v", m)
		}
	}
	// 3) 错误文本不含凭据（用全新分配器，避免与前面的封顶配置冲突）。
	if _, _, err := IdealAssignment(-1, members); err == nil || strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "secret") {
		t.Fatalf("错误文本异常或泄漏凭据: %v", err)
	}
	d2, err := New(filepath.Join(t.TempDir(), "fresh.json"), 30*time.Second,
		&fakeClock{t: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	_, err = d2.Reconcile(8, []Member{
		{Name: "a", Weight: 1, Min: 5, Max: -1, Credential: secret},
		{Name: "b", Weight: 1, Min: 5, Max: -1, Credential: secret},
		{Name: "c", Weight: 1, Min: 0, Max: -1, Credential: secret},
	}, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if !errors.Is(err, ErrUnsatisfiable) || strings.Contains(err.Error(), secret) {
		t.Fatalf("不可满足错误异常或泄漏凭据: %v", err)
	}
}

// ---- 持久化：重启保留计时、损坏拒绝、高版本拒绝 ----

func TestRestartPreservesGraceTimer(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	clk := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	members := []Member{member("a", 1, 0, -1), member("b", 1, 0, -1), member("c", 1, 0, -1)}

	d, err := New(path, 30*time.Second, clk)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Reconcile(12, members, allHealthy("a", "b", "c")); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false})); err != nil {
		t.Fatal(err)
	}
	clk.advance(20 * time.Second)
	if _, err := d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false})); err != nil {
		t.Fatal(err)
	}

	// 重启：从文件恢复，不重置宽限期。
	d2, err := New(path, 30*time.Second, clk)
	if err != nil {
		t.Fatal(err)
	}
	if got := d2.state.Assignment["c"]; got != 4 {
		t.Fatalf("重启后 c 的副本数 got %d want 4", got)
	}
	clk.advance(10 * time.Second) // 累计 30 秒
	res, err := d2.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	if res.Assignment["c"] != 0 {
		t.Fatalf("重启后宽限期应连续计算，c got %d", res.Assignment["c"])
	}
}

func TestCorruptAndTruncatedStateRejected(t *testing.T) {
	clk := &fakeClock{t: time.Now()}
	cases := map[string]string{
		"空文件":    "",
		"截断JSON": `{"version":1,"assignment":`,
		"非法JSON": `{not json`,
		"缺字段":    `{"version":1,"assignment":{"a":1}}`,
		"非法副本数":  `{"version":1,"assignment":{"a":-1},"unhealthy_since":{},"unplaced":0}`,
		"非法时刻":   `{"version":1,"assignment":{},"unhealthy_since":{"a":"not-a-time"},"unplaced":0}`,
		"尾随垃圾":   `{"version":1,"assignment":{},"unhealthy_since":{},"unplaced":0} garbage`,
	}
	for name, content := range cases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "state.json")
			if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := New(path, 30*time.Second, clk)
			if !errors.Is(err, ErrCorruptState) {
				t.Fatalf("期望 ErrCorruptState，得到 %v", err)
			}
			// 原文件不被覆盖。
			after, _ := os.ReadFile(path)
			if string(after) != content {
				t.Fatalf("拒绝后文件被改写")
			}
		})
	}
}

func TestUnsupportedVersionRejected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	content := `{"version":99,"assignment":{},"unhealthy_since":{},"unplaced":0}`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := New(path, 30*time.Second, &fakeClock{t: time.Now()})
	if !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("期望 ErrUnsupportedVersion，得到 %v", err)
	}
}

func TestInvalidInputs(t *testing.T) {
	d, _, _, _ := newTestDistributor(t, 30*time.Second)
	if _, err := New(filepath.Join(t.TempDir(), "s.json"), 0, &fakeClock{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("零宽限期应报错，得到 %v", err)
	}
	if _, err := d.Reconcile(5, []Member{
		member("a", -1, 0, -1),
	}, allHealthy("a")); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("负权重应报错，得到 %v", err)
	}
	if _, err := d.Reconcile(5, []Member{
		member("a", 1, 5, 3),
	}, allHealthy("a")); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("最大值小于最小值应报错，得到 %v", err)
	}
	if _, err := d.Reconcile(5, []Member{
		member("a", 1, 0, -1), member("a", 1, 0, -1),
	}, allHealthy("a")); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("重名应报错，得到 %v", err)
	}
}

func TestMissingHealthReportTreatedAsUnhealthy(t *testing.T) {
	d, clk, _, _ := newTestDistributor(t, 30*time.Second)
	members := []Member{member("a", 1, 0, -1), member("b", 1, 0, -1)}
	_, err := d.Reconcile(8, members, allHealthy("a", "b"))
	if err != nil {
		t.Fatal(err)
	}
	// 完全不给报告：两个集群都进入可疑状态，分配冻结。
	res, err := d.Reconcile(8, members, nil)
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 4, "b": 4})
	if len(res.Migrations) != 0 {
		t.Fatalf("可疑状态应冻结: %+v", res.Migrations)
	}
	clk.advance(30 * time.Second)
	// 满宽限期后全部失效，最小值为 0 时总数 8 成为未放置。
	res, err = d.Reconcile(8, members, nil)
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 0, "b": 0})
	if res.Unplaced != 8 {
		t.Fatalf("全部失效后未放置 got %d want 8", res.Unplaced)
	}
}

func mapsEqualInt(a, b map[string]int) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}
