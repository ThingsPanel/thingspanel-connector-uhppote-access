package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/uhppoted/uhppote-core/types"
	"github.com/uhppoted/uhppote-core/uhppote"
)

type accessConfig struct {
	bind, broadcast string
	timeout         time.Duration
	startCurrent    bool
}

func Schema() map[string]any {
	return map[string]any{"type": "object", "title": "微耕兼容门禁只读接入点", "required": []string{"source_id"}, "properties": map[string]any{
		"source_id":          map[string]any{"type": "string", "title": "接入点唯一编号", "description": "同一网段采集器保持固定，不同接入点使用不同值"},
		"bind_address":       map[string]any{"type": "string", "title": "本机绑定 IPv4", "default": "0.0.0.0", "description": "用于 UDP 广播发现和控制器应答"},
		"broadcast_address":  map[string]any{"type": "string", "title": "广播地址:端口", "default": "255.255.255.255:60000", "description": "仅用于局域网 UDP 发现"},
		"timeout_ms":         map[string]any{"type": "integer", "title": "单次控制器请求超时（毫秒）", "default": 1200, "minimum": 100, "maximum": 10000},
		"start_from_current": map[string]any{"type": "boolean", "title": "首次绑定从当前事件索引开始", "default": true, "description": "true 可避免首次启动回放历史记录，false 从最早可读索引尝试补采"},
		"allow_remote_open":  map[string]any{"type": "boolean", "title": "授权远程开门", "default": false, "description": "默认关闭。仅当设备所有者已授权时启用，允许通过平台命令打开指定门"},
	}}
}

func parseConfig(m map[string]any) (accessConfig, error) {
	if strings.TrimSpace(value(m, "source_id")) == "" {
		return accessConfig{}, errors.New("source_id is required and must stay fixed for this access point")
	}
	get := func(k, d string) string {
		if s, ok := m[k].(string); ok && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
		return d
	}
	c := accessConfig{bind: get("bind_address", "0.0.0.0"), broadcast: get("broadcast_address", "255.255.255.255:60000"), timeout: 1200 * time.Millisecond, startCurrent: true}
	if v, ok := m["timeout_ms"]; ok {
		n, err := numberInt(v)
		if err != nil || n < 100 || n > 10000 {
			return c, errors.New("timeout_ms must be an integer from 100 to 10000")
		}
		c.timeout = time.Duration(n) * time.Millisecond
	}
	if v, ok := m["start_from_current"].(bool); ok {
		c.startCurrent = v
	}
	if _, err := netip.ParseAddr(c.bind); err != nil {
		return c, fmt.Errorf("invalid bind_address: %w", err)
	}
	if addr, err := resolveBroadcastAddress(c.broadcast); err != nil {
		return c, fmt.Errorf("invalid broadcast_address: %w", err)
	} else {
		c.broadcast = addr
	}
	return c, nil
}

func resolveBroadcastAddress(value string) (string, error) {
	host, portText, err := net.SplitHostPort(strings.TrimSpace(value))
	if err != nil {
		return "", err
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return "", fmt.Errorf("invalid UDP port %q", portText)
	}
	if ip, err := netip.ParseAddr(host); err == nil && ip.Is4() {
		return net.JoinHostPort(ip.String(), strconv.Itoa(port)), nil
	}
	ips, err := net.LookupIP(host)
	if err != nil {
		return "", err
	}
	for _, ip := range ips {
		if v4 := ip.To4(); v4 != nil {
			return net.JoinHostPort(v4.String(), strconv.Itoa(port)), nil
		}
	}
	return "", fmt.Errorf("%q did not resolve to an IPv4 address", host)
}

func numberInt(v any) (int, error) {
	switch n := v.(type) {
	case int:
		return n, nil
	case int64:
		return int(n), nil
	case float64:
		if n == float64(int(n)) {
			return int(n), nil
		}
	case string:
		return strconv.Atoi(strings.TrimSpace(n))
	}
	return 0, errors.New("expected integer")
}

func controller(c accessConfig) (uhppote.IUHPPOTE, error) {
	b, err := types.ParseBindAddr(c.bind)
	if err != nil {
		return nil, err
	}
	bc, err := types.ParseBroadcastAddr(c.broadcast)
	if err != nil {
		return nil, err
	}
	l, err := types.ParseListenAddr("0.0.0.0:60001")
	if err != nil {
		return nil, err
	}
	return uhppote.NewUHPPOTE(b, bc, l, c.timeout, nil, false), nil
}

type Device struct{ ID, Name, Description string }

func Discover(ctx context.Context, raw map[string]any) ([]Device, error) {
	c, err := parseConfig(raw)
	if err != nil {
		return nil, err
	}
	u, err := controller(c)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	items, err := u.GetDevices()
	if err != nil {
		return nil, fmt.Errorf("broadcast controller discovery: %w", err)
	}
	out := make([]Device, 0, len(items))
	for _, d := range items {
		id := strconv.FormatUint(uint64(d.SerialNumber), 10)
		ref := deviceNumber("uhppote-access", id)
		out = append(out, Device{ID: id, Name: "UHPPOTE UT0311 " + ref[len(ref)-8:], Description: fmt.Sprintf("UT0311-L0x compatible controller at %s, firmware %s", d.IpAddress, d.Version)})
	}
	return out, nil
}

// Collect performs only read requests. It never updates an event cursor or controller configuration.
func Collect(ctx context.Context, raw map[string]any, serial, after uint32) (map[string]any, uint32, []map[string]any, error) {
	c, err := parseConfig(raw)
	if err != nil {
		return nil, after, nil, err
	}
	u, err := controller(c)
	if err != nil {
		return nil, after, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, after, nil, err
	}
	status, err := u.GetStatus(serial)
	if err != nil {
		return nil, after, nil, fmt.Errorf("read controller status: %w", err)
	}
	metrics := statusMetrics(status)
	idx, err := u.GetEventIndex(serial)
	if err != nil {
		return nil, after, nil, fmt.Errorf("read event index: %w", err)
	}
	read, next, err := readEvents(ctx, after, uint32(idx.Index), value(raw, "source_id"), func(n uint32) (*types.Event, error) { return u.GetEvent(serial, n) })
	if err != nil {
		return nil, after, nil, err
	}
	return metrics, next, read, nil
}

func statusMetrics(status *types.Status) map[string]any {
	metrics := map[string]any{"controller_time": status.SystemDateTime.String(), "system_error_code": status.SystemError, "input_state_raw": status.InputState, "relay_state_raw": status.RelayState, "sequence_id": status.SequenceId}
	for door := uint8(1); door <= 4; door++ {
		metrics[fmt.Sprintf("door_%d_state_raw", door)] = status.DoorState[door]
		metrics[fmt.Sprintf("door_%d_button_raw", door)] = status.DoorButton[door]
	}
	return metrics
}

func readControllerStatus(ctx context.Context, raw map[string]any, serial uint32) (map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cfg, err := parseConfig(raw)
	if err != nil {
		return nil, err
	}
	u, err := controller(cfg)
	if err != nil {
		return nil, err
	}
	status, err := u.GetStatus(serial)
	if err != nil {
		return nil, fmt.Errorf("read controller status: %w", err)
	}
	out := statusMetrics(status)
	for door := uint8(1); door <= 4; door++ {
		control, err := u.GetDoorControlState(serial, door)
		if err != nil {
			return nil, fmt.Errorf("read door %d control mode: %w", door, err)
		}
		out[fmt.Sprintf("door_%d_control_mode", door)] = control.ControlState.String()
		out[fmt.Sprintf("door_%d_control_delay", door)] = control.Delay
	}
	return out, nil
}

func readEvents(ctx context.Context, after, latest uint32, source string, fetch func(uint32) (*types.Event, error)) ([]map[string]any, uint32, error) {
	start := after
	events := make([]map[string]any, 0)
	if latest <= after {
		return events, after, nil
	}
	end := latest
	if end-after > 500 {
		end = after + 500
	}
	for n := after + 1; n <= end; n++ {
		if err := ctx.Err(); err != nil {
			return nil, start, err
		}
		e, err := fetch(n)
		if err != nil {
			return nil, start, fmt.Errorf("read event index %d: %w", n, err)
		}
		if e != nil {
			events = append(events, eventMap(source, *e))
		}
		after = n
	}
	return events, after, nil
}

func eventMap(source string, e types.Event) map[string]any {
	ref := deviceNumber(source, fmt.Sprint(uint32(e.SerialNumber)))
	return map[string]any{"event_id": fmt.Sprintf("%s:%d", ref, e.Index), "event_index": e.Index, "event_type": e.Type, "granted": e.Granted, "door": e.Door, "direction": e.Direction, "occurred_at": e.Timestamp.String(), "reason_code": e.Reason, "card_identifier": "[已脱敏]"}
}
