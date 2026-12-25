package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"go.yaml.in/yaml/v3"

	"portpool/internal/protocol"
)

// JoinState là mã tham gia đang chờ hoặc vừa dùng.
type JoinState struct {
	CodeHash string    `yaml:"code_hash"`
	Expires  time.Time `yaml:"expires"`
	Used     bool      `yaml:"used,omitempty"`
}

// AgentEntry là một agent trong agents.yaml.
type AgentEntry struct {
	Allow     []string   `yaml:"allow,flow"`
	TokenHash string     `yaml:"token_hash,omitempty"`
	Join      *JoinState `yaml:"join,omitempty"`
}

// Allows cho biết agent có được đăng ký service không.
func (e *AgentEntry) Allows(service string) bool {
	for _, s := range e.Allow {
		if s == service {
			return true
		}
	}
	return false
}

// Agents là nội dung agents.yaml.
type Agents map[string]*AgentEntry

type agentsFile struct {
	Agents Agents `yaml:"agents"`
}

// LoadAgents đọc agents.yaml. File chưa có thì coi như chưa có agent nào.
func LoadAgents(path string) (Agents, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return Agents{}, nil
	}
	if err != nil {
		return nil, err
	}
	var f agentsFile
	if err := decode(data, &f); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	for name, e := range f.Agents {
		if !protocol.ValidName(name) || e == nil {
			return nil, fmt.Errorf("%s: agent %q không hợp lệ", path, name)
		}
		if e.TokenHash != "" && !protocol.ValidHash(e.TokenHash) {
			return nil, fmt.Errorf("%s: token_hash của %s sai định dạng", path, name)
		}
	}
	if f.Agents == nil {
		f.Agents = Agents{}
	}
	return f.Agents, nil
}

// UpdateAgents sửa agents.yaml dưới khóa file. fn trả lỗi thì không ghi gì.
func UpdateAgents(path string, fn func(Agents) error) (Agents, error) {
	unlock, err := lockFile(path + ".lock")
	if err != nil {
		return nil, fmt.Errorf("khóa %s: %w", path, err)
	}
	defer unlock()
	a, err := LoadAgents(path)
	if err != nil {
		return nil, err
	}
	if err := fn(a); err != nil {
		return nil, err
	}
	b, err := yaml.Marshal(agentsFile{a})
	if err != nil {
		return nil, err
	}
	head := []byte("# Do portpool gen, join, revoke quản lý.\n")
	return a, WriteFileAtomic(path, append(head, b...), 0o600)
}

// WriteFileAtomic ghi qua file tạm rồi đổi tên, để không bao giờ có file dở dang.
func WriteFileAtomic(path string, data []byte, mode os.FileMode) error {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+"-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = f.Chmod(mode); err == nil {
		if _, err = f.Write(data); err == nil {
			err = f.Sync()
		}
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
