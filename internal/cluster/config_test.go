package cluster

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "node.yaml")
	err := os.WriteFile(path, []byte(`
node_id: node1
listen_addr: ":8080"
replication_n: 3
read_r: 2
write_w: 2
nodes:
  - id: node1 api: "http://node1:8080"
  - id: node2 api: "http://node2:8080"
`), 0644)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NodeID != "node1" || len(cfg.Nodes) != 2 || cfg.Nodes[1].APIAddr != "http://node2:8080" {
		t.Fatalf("unexpected config: %#v", cfg)
	}
}
