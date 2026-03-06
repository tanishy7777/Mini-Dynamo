package cluster

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
)

type Config struct {
	NodeID           string
	ListenAddr       string
	GRPCAddr         string
	HTTPAddr         string
	DataDir          string
	ReplicationN     int
	ReadR            int
	WriteW           int
	VNodes           int
	ReplicaTimeoutMS int
	Nodes            []Node
}

type Node struct {
	ID       string
	APIAddr  string
	GRPCAddr string
}

func DefaultConfig() Config {
	return Config{
		ListenAddr:       ":8080",
		GRPCAddr:         ":9090",
		HTTPAddr:         ":9090",
		DataDir:          "data",
		ReplicationN:     3,
		ReadR:            2,
		WriteW:           2,
		VNodes:           128,
		ReplicaTimeoutMS: 300,
	}
}

func Load(path string) (Config, error) {
	cfg := DefaultConfig()
	f, err := os.Open(path)
	if err != nil {
		return cfg, err
	}
	defer f.Close()

	section := ""
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasSuffix(line, ":") {
			section = strings.TrimSuffix(line, ":")
			continue
		}
		if section == "nodes" && strings.HasPrefix(line, "-") {
			node := parseNodeLine(strings.TrimSpace(strings.TrimPrefix(line, "-")))
			if node.ID != "" && node.APIAddr != "" {
				cfg.Nodes = append(cfg.Nodes, node)
			}
			continue
		}
		kv := strings.SplitN(line, ":", 2)
		if len(kv) != 2 {
			continue
		}
		key := strings.TrimSpace(kv[0])
		val := strings.Trim(strings.TrimSpace(kv[1]), `"`)
		switch key {
		case "node_id":
			cfg.NodeID = val
		case "listen_addr":
			cfg.ListenAddr = val
		case "grpc_addr":
			cfg.GRPCAddr = val
		case "http_addr":
			cfg.HTTPAddr = val
		case "data_dir":
			cfg.DataDir = val
		case "replication_n":
			cfg.ReplicationN = mustAtoi(val, cfg.ReplicationN)
		case "read_r":
			cfg.ReadR = mustAtoi(val, cfg.ReadR)
		case "write_w":
			cfg.WriteW = mustAtoi(val, cfg.WriteW)
		case "vnodes":
			cfg.VNodes = mustAtoi(val, cfg.VNodes)
		case "replica_timeout_ms":
			cfg.ReplicaTimeoutMS = mustAtoi(val, cfg.ReplicaTimeoutMS)
		}
	}
	if err := scanner.Err(); err != nil {
		return cfg, err
	}
	if cfg.NodeID == "" {
		return cfg, fmt.Errorf("node_id is required")
	}
	if len(cfg.Nodes) == 0 {
		return cfg, fmt.Errorf("at least one node is required")
	}
	return cfg, nil
}

func mustAtoi(s string, fallback int) int {
	n, err := strconv.Atoi(s)
	if err != nil {
		return fallback
	}
	return n
}

func parseNodeLine(line string) Node {
	fields := strings.Fields(line)
	node := Node{}
	for i := 0; i < len(fields); i++ {
		key := strings.TrimSuffix(fields[i], ":")
		if key != "id" && key != "api" && key != "grpc" {
			continue
		}
		value := ""
		if strings.Contains(fields[i], ":") {
			parts := strings.SplitN(fields[i], ":", 2)
			if parts[1] != "" {
				value = parts[1]
			}
		}
		if value == "" && i+1 < len(fields) {
			i++
			value = fields[i]
		}
		value = strings.Trim(value, `"`)
		switch key {
		case "id":
			node.ID = value
		case "api":
			node.APIAddr = value
		case "grpc":
			node.GRPCAddr = value
		}
	}
	return node
}
