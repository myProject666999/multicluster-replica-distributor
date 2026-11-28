package distributor

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// currentStateVersion 是本实现能够读写的状态文件版本。
const currentStateVersion = 1

// onDiskState 是状态文件的 JSON 表示。字段全部为显式命名的普通类型，
// 不包含任何成员集群的凭据字符串。
type onDiskState struct {
	Version        int               `json:"version"`
	Assignment     map[string]int    `json:"assignment"`
	UnhealthySince map[string]string `json:"unhealthy_since"`
	Unplaced       int               `json:"unplaced"`
}

// 状态文件损坏相关错误。
var (
	// ErrCorruptState 文件被截断、内容不是合法 JSON 或语义不合法。
	ErrCorruptState = errors.New("状态文件损坏或格式无法识别")
	// ErrUnsupportedVersion 状态文件版本高于本实现支持的版本。
	ErrUnsupportedVersion = errors.New("状态文件版本不受支持")
)

const timeLayout = time.RFC3339Nano

// loadState 读取并校验状态文件。文件不存在时返回空状态而非错误，
// 这样首次启动可以直接创建。任何无法识别的内容都原样保留、不覆盖。
func loadState(path string) (state, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return freshState(), nil
	}
	if err != nil {
		return state{}, err
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return state{}, fmt.Errorf("%w: 文件被截断", ErrCorruptState)
	}

	var disk onDiskState
	dec := json.NewDecoder(bytes.NewReader(raw))
	// 不允许尾随垃圾，也不允许多个 JSON 值拼接。
	if err := dec.Decode(&disk); err != nil {
		return state{}, fmt.Errorf("%w: JSON 无法解析: %v", ErrCorruptState, err)
	}
	if dec.More() {
		return state{}, fmt.Errorf("%w: 文件包含多余的 JSON 值", ErrCorruptState)
	}

	if disk.Version > currentStateVersion {
		return state{}, fmt.Errorf("%w: 文件版本 %d，支持的最高版本 %d",
			ErrUnsupportedVersion, disk.Version, currentStateVersion)
	}
	if disk.Version < 1 {
		return state{}, fmt.Errorf("%w: 非法版本号 %d", ErrCorruptState, disk.Version)
	}
	if disk.Assignment == nil {
		return state{}, fmt.Errorf("%w: 缺少 assignment 字段", ErrCorruptState)
	}
	if disk.UnhealthySince == nil {
		return state{}, fmt.Errorf("%w: 缺少 unhealthy_since 字段", ErrCorruptState)
	}

	st := freshState()
	st.Unplaced = disk.Unplaced
	for name, n := range disk.Assignment {
		if name == "" || n < 0 {
			return state{}, fmt.Errorf("%w: assignment 中存在非法条目 %q=%d",
				ErrCorruptState, name, n)
		}
		st.Assignment[name] = n
	}
	for name, ts := range disk.UnhealthySince {
		if name == "" {
			return state{}, fmt.Errorf("%w: unhealthy_since 中存在空名称", ErrCorruptState)
		}
		t, err := time.Parse(timeLayout, ts)
		if err != nil {
			return state{}, fmt.Errorf("%w: 集群 %s 的时刻无法解析", ErrCorruptState, name)
		}
		st.UnhealthySince[name] = t
	}
	return st, nil
}

// saveState 以“先写临时文件再改名”的方式原子写入状态。
// 失败时临时文件会被清理，原状态文件保持不变。
func saveState(path string, st state, version int) error {
	disk := onDiskState{
		Version:        version,
		Assignment:     st.Assignment,
		UnhealthySince: make(map[string]string, len(st.UnhealthySince)),
		Unplaced:       st.Unplaced,
	}
	for name, t := range st.UnhealthySince {
		disk.UnhealthySince[name] = t.Format(timeLayout)
	}
	payload, err := json.MarshalIndent(&disk, "", "  ")
	if err != nil {
		return err
	}
	payload = append(payload, '\n')

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".state-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpName) }
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		cleanup()
		return err
	}
	return nil
}
