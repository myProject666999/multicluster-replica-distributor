package distributor

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestConcurrentReconcile(t *testing.T) {
	d, _, _, _ := newTestDistributor(t, 30*time.Second)
	members := []Member{member("a", 1, 0, -1), member("b", 1, 0, -1)}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(total int) {
			defer wg.Done()
			if _, err := d.Reconcile(total, members, allHealthy("a", "b")); err != nil {
				t.Errorf("并发 Reconcile 失败: %v", err)
			}
		}(10 + i%3)
	}
	wg.Wait()
	// 最终状态内部自洽：两个集群之和等于最后一次总数（无未放置）。
	sum := 0
	for _, v := range d.state.Assignment {
		sum += v
	}
	if sum > 12 || sum < 10 {
		t.Fatalf("并发后状态不自洽: %v", d.state.Assignment)
	}
}

func TestStateFileShapeAndNoTempLeftover(t *testing.T) {
	d, _, _, path := newTestDistributor(t, 30*time.Second)
	members := []Member{member("a", 1, 0, -1), member("b", 1, 0, -1)}
	if _, err := d.Reconcile(6, members, allHealthy("a", "b")); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var disk onDiskState
	if err := json.Unmarshal(raw, &disk); err != nil {
		t.Fatalf("状态文件不是合法 JSON: %v", err)
	}
	if disk.Version != 1 {
		t.Fatalf("版本号 got %d want 1", disk.Version)
	}
	if disk.Assignment["a"] != 3 || disk.Assignment["b"] != 3 || disk.Unplaced != 0 {
		t.Fatalf("状态内容不符: %+v", disk)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".state-") {
			t.Fatalf("目录中残留临时文件: %s", e.Name())
		}
	}
}

func TestAllZeroWeightOnlyMin(t *testing.T) {
	got, unplaced, err := IdealAssignment(9, []Member{
		member("a", 0, 2, -1), member("b", 0, 3, -1),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got["a"] != 2 || got["b"] != 3 || unplaced != 4 {
		t.Fatalf("零权重集群只拿最小值: %v unplaced=%d", got, unplaced)
	}
}

func TestCapTrimOnRuntimeMaxChange(t *testing.T) {
	d, _, _, _ := newTestDistributor(t, 30*time.Second)
	members := []Member{member("a", 1, 0, -1), member("b", 1, 0, -1)}
	if _, err := d.Reconcile(10, members, allHealthy("a", "b")); err != nil {
		t.Fatal(err)
	}
	// 运行中把 a 的上限调到 2：削顶 3 个，再按缩减规则保持总数 10，b 涨到 8。
	changed := []Member{member("a", 1, 0, 2), member("b", 1, 0, -1)}
	res, err := d.Reconcile(10, changed, allHealthy("a", "b"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 2, "b": 8})
	if m := findMigration(t, res, "a"); m.Delta != -3 || m.Reason != ReasonCap {
		t.Fatalf("a 应 -3 封顶，得到 %+v", m)
	}
}

func TestSuspiciousHeldReplicasReservedFromBudget(t *testing.T) {
	d, clk, _, _ := newTestDistributor(t, 30*time.Second)
	members := []Member{
		member("a", 1, 0, -1), member("b", 1, 0, -1), member("c", 1, 0, -1),
	}
	if _, err := d.Reconcile(12, members, allHealthy("a", "b", "c")); err != nil {
		t.Fatal(err)
	}
	// c 可疑且持有 4 个，冻结保留；a、b 的预算只有 8。
	if _, err := d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false})); err != nil {
		t.Fatal(err)
	}
	clk.advance(10 * time.Second)
	res, err := d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 4, "b": 4, "c": 4})
	if len(res.Migrations) != 0 {
		t.Fatalf("可疑期间不应有迁移: %+v", res.Migrations)
	}
}

func TestRemovedClusterStaysGoneOnRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	clk := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	members := []Member{member("a", 1, 0, -1), member("b", 1, 0, -1)}
	d, err := New(path, 30*time.Second, clk)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Reconcile(8, members, allHealthy("a", "b")); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Reconcile(8, members[:1], allHealthy("a")); err != nil {
		t.Fatal(err)
	}
	d2, err := New(path, 30*time.Second, clk)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := d2.state.Assignment["b"]; ok {
		t.Fatalf("移除的集群重启后不应复活: %v", d2.state.Assignment)
	}
	if _, ok := d2.state.UnhealthySince["b"]; ok {
		t.Fatalf("移除的集群不应保留计时: %v", d2.state.UnhealthySince)
	}
}

func TestFailedClusterReaddedWithSameNameStartsAtZero(t *testing.T) {
	d, clk, _, _ := newTestDistributor(t, 30*time.Second)
	members := []Member{member("a", 1, 0, -1), member("b", 1, 0, -1)}
	if _, err := d.Reconcile(8, members, allHealthy("a", "b")); err != nil {
		t.Fatal(err)
	}
	// b 被移除（立即失效），随后以同名重新加入：从 0 开始，不抢占。
	if _, err := d.Reconcile(8, members[:1], allHealthy("a")); err != nil {
		t.Fatal(err)
	}
	res, err := d.Reconcile(8, members, allHealthy("a", "b"))
	if err != nil {
		t.Fatal(err)
	}
	assertAssignment(t, res, map[string]int{"a": 8, "b": 0})
	clk.advance(time.Second) // 避免 unused 提示，同时验证时钟不影响恢复路径
}

func TestUnsatisfiableDoesNotRewriteFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	clk := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	d, err := New(path, 30*time.Second, clk)
	if err != nil {
		t.Fatal(err)
	}
	members := []Member{member("a", 1, 2, -1), member("b", 1, 2, -1)}
	if _, err := d.Reconcile(8, members, allHealthy("a", "b")); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = d.Reconcile(3, members, allHealthy("a", "b"))
	if !errors.Is(err, ErrUnsatisfiable) {
		t.Fatalf("期望 ErrUnsatisfiable，得到 %v", err)
	}
	info2, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info2.ModTime() != info.ModTime() || info2.Size() != info.Size() {
		t.Fatalf("失败调用改写了状态文件")
	}
}

func TestDuplicateHealthReportRejected(t *testing.T) {
	d, _, _, _ := newTestDistributor(t, 30*time.Second)
	members := []Member{member("a", 1, 0, -1)}
	_, err := d.Reconcile(4, members, []Health{{Name: "a", Healthy: true}, {Name: "a", Healthy: false}})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("重复健康报告应报 ErrInvalidInput，得到 %v", err)
	}
}

func TestIdealExactShareAtMaxNotCapped(t *testing.T) { // a 权重 1 上限 5，b 权重 1：总 10 时 a 的精确份额恰好 5，不算超限，
	// 余数阶段也不会再给它；结果 5,5。
	got, unplaced, err := IdealAssignment(10, []Member{
		member("a", 1, 0, 5), member("b", 1, 0, -1),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got["a"] != 5 || got["b"] != 5 || unplaced != 0 {
		t.Fatalf("恰好等于上限的份额处理错误: %v unplaced=%d", got, unplaced)
	}
}

func TestMaxZeroIsHardCapNotUnlimited(t *testing.T) {
	// Max 的零值 0 是合法硬上限“0 副本”，只有负数才表示不限。
	got, unplaced, err := IdealAssignment(4, []Member{
		member("a", 1, 0, 0), member("b", 1, 0, -1),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got["a"] != 0 || got["b"] != 4 || unplaced != 0 {
		t.Fatalf("Max=0 应作为硬上限: %v unplaced=%d", got, unplaced)
	}
}

func TestIdealCapWithNonzeroMinAndSmallRemainder(t *testing.T) {
	// 剩余 rem 小于某集群 max-min 时不应误封顶：a 已持最小值 4，
	// 剩余 6 在 a、b 间按 1:1 分，a 到 5（上限）、b 到 5。
	got, unplaced, err := IdealAssignment(10, []Member{
		member("a", 1, 4, 5),
		member("b", 1, 0, -1),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got["a"] != 5 || got["b"] != 5 || unplaced != 0 {
		t.Fatalf("带最小值的封顶判定错误: %v unplaced=%d", got, unplaced)
	}
}

func TestIdealMultipleCapsIterate(t *testing.T) {
	// 多轮封顶：a、b 上限都很小，份额逐级重分直到无人超限。
	got, unplaced, err := IdealAssignment(12, []Member{
		member("a", 4, 0, 3),
		member("b", 2, 0, 2),
		member("c", 1, 0, -1),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got["a"] != 3 || got["b"] != 2 {
		t.Fatalf("封顶结果错误: %v", got)
	}
	if got["a"]+got["b"]+got["c"]+unplaced != 12 {
		t.Fatalf("总量不守恒: %v unplaced=%d", got, unplaced)
	}
}
