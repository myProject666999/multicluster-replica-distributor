package distributor

import (
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// Example 演示题面中的故障时间线：c 失效后缺口补到 a、b，
// 所有时刻都由注入的假时钟给出，不使用 sleep。
func Example() {
	dir, err := os.MkdirTemp("", "distributor-example-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	clk := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	d, err := New(filepath.Join(dir, "state.json"), 30*time.Second, clk)
	if err != nil {
		panic(err)
	}
	members := []Member{
		{Name: "a", Weight: 3, Max: -1},
		{Name: "b", Weight: 2, Max: -1},
		{Name: "c", Weight: 1, Max: -1},
	}

	// 初始理想分配 6,4,2。
	res, _ := d.Reconcile(12, members, allHealthy("a", "b", "c"))
	fmt.Printf("初始: a=%d b=%d c=%d\n", res.Assignment["a"], res.Assignment["b"], res.Assignment["c"])

	// c 在时刻 0 报告不健康：进入可疑状态，分配冻结。
	res, _ = d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	fmt.Printf("可疑: a=%d b=%d c=%d 迁移数=%d\n",
		res.Assignment["a"], res.Assignment["b"], res.Assignment["c"], len(res.Migrations))

	// 满 30 秒宽限期：c 失效，缺口按差额补给 a、b。
	clk.advance(30 * time.Second)
	res, _ = d.Reconcile(12, members, reports(map[string]bool{"a": true, "b": true, "c": false}))
	fmt.Printf("失效: a=%d b=%d c=%d\n", res.Assignment["a"], res.Assignment["b"], res.Assignment["c"])
	for _, m := range res.Migrations {
		fmt.Printf("  迁移 %s %d (%s)\n", m.Cluster, m.Delta, m.Reason)
	}

	// c 恢复健康但不抢占：副本不收回。
	res, _ = d.Reconcile(12, members, allHealthy("a", "b", "c"))
	fmt.Printf("恢复: a=%d b=%d c=%d 迁移数=%d\n",
		res.Assignment["a"], res.Assignment["b"], res.Assignment["c"], len(res.Migrations))

	// Output:
	// 初始: a=6 b=4 c=2
	// 可疑: a=6 b=4 c=2 迁移数=0
	// 失效: a=7 b=5 c=0
	//   迁移 a 1 (扩容)
	//   迁移 b 1 (扩容)
	//   迁移 c -2 (宽限期届满)
	// 恢复: a=7 b=5 c=0 迁移数=0
}
