package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	sdk "github.com/thingspanel/device-connector-sdk-go"
)

type handler struct {
	info      sdk.ConnectorInfo
	mu        sync.RWMutex
	bound     map[string]map[string]any
	tokens    map[string]string
	clients   map[string]mqtt.Client
	cursors   map[string]uint32
	reconcile chan struct{}
}

func newHandler(info sdk.ConnectorInfo) *handler {
	return &handler{info: info, bound: map[string]map[string]any{}, tokens: map[string]string{}, clients: map[string]mqtt.Client{}, cursors: map[string]uint32{}, reconcile: make(chan struct{}, 1)}
}
func (h *handler) FormConfig(ctx context.Context) (sdk.FormConfig, error) {
	return sdk.FormConfig{Schema: Schema()}, nil
}
func (h *handler) FormConfigFor(ctx context.Context, req sdk.FormConfigRequest) (sdk.FormConfig, error) {
	if req.FormType == "CFG" {
		return sdk.FormConfig{Schema: map[string]any{"type": "object", "title": "设备配置", "properties": map[string]any{}}}, nil
	}
	return h.FormConfig(ctx)
}
func (h *handler) RawFormDataFor(_ context.Context, req sdk.FormConfigRequest) (any, bool, error) {
	if req.FormType == "VCRT" {
		return map[string]any{}, true, nil
	}
	return nil, false, nil
}

func (h *handler) ListDevices(ctx context.Context, req sdk.DeviceListRequest) (sdk.DeviceListResponse, error) {
	var raw map[string]any
	if err := json.Unmarshal([]byte(req.Voucher), &raw); err != nil {
		return sdk.DeviceListResponse{}, fmt.Errorf("invalid access-point voucher: %w", err)
	}
	if _, err := parseConfig(raw); err != nil {
		return sdk.DeviceListResponse{}, err
	}
	items, err := Discover(ctx, raw)
	if err != nil {
		return sdk.DeviceListResponse{}, err
	}
	list := make([]sdk.DiscoveredDevice, 0, len(items))
	seen := map[string]bool{}
	for _, d := range items {
		if d.ID == "" || seen[d.ID] {
			return sdk.DeviceListResponse{}, fmt.Errorf("empty or duplicate controller serial")
		}
		seen[d.ID] = true
		list = append(list, sdk.DiscoveredDevice{DeviceName: d.Name, DeviceNumber: deviceNumber(value(raw, "source_id"), d.ID), Description: d.Description, ProtocolConfig: marshal(map[string]any{"remote_id": d.ID})})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].DeviceNumber < list[j].DeviceNumber })
	page, size := req.Page, req.PageSize
	if page < 1 {
		page = 1
	}
	if size < 1 {
		size = 10
	}
	start := (page - 1) * size
	if start >= len(list) {
		return sdk.DeviceListResponse{Total: len(list), List: []sdk.DiscoveredDevice{}}, nil
	}
	end := min(start+size, len(list))
	return sdk.DeviceListResponse{Total: len(list), List: list[start:end]}, nil
}

func (h *handler) OnDeviceAdd(_ context.Context, req sdk.DeviceAddRequest) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.tokens[req.DeviceID] != req.AccessToken || !sameConfig(h.bound[req.DeviceID], req.DeviceConfig) {
		h.dropClient(req.DeviceID)
		delete(h.cursors, req.DeviceID)
	}
	h.bound[req.DeviceID] = clone(req.DeviceConfig)
	h.tokens[req.DeviceID] = req.AccessToken
	return nil
}
func (h *handler) OnConfigUpdate(_ context.Context, req sdk.ConfigUpdateRequest) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !sameConfig(h.bound[req.DeviceID], req.DeviceConfig) {
		delete(h.cursors, req.DeviceID)
	}
	h.bound[req.DeviceID] = clone(req.DeviceConfig)
	return nil
}
func (h *handler) OnDeviceDelete(_ context.Context, req sdk.DeviceDeleteRequest) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.bound, req.DeviceID)
	delete(h.tokens, req.DeviceID)
	delete(h.cursors, req.DeviceID)
	h.dropClient(req.DeviceID)
	return nil
}
func (h *handler) dropClient(id string) {
	if c := h.clients[id]; c != nil {
		c.Disconnect(250)
		delete(h.clients, id)
	}
}
func (h *handler) OnEvent(context.Context, sdk.EventNotification) error {
	select {
	case h.reconcile <- struct{}{}:
	default:
	}
	return nil
}

func (h *handler) snapshot() (map[string]map[string]any, map[string]string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	cfg := map[string]map[string]any{}
	tok := map[string]string{}
	for id, c := range h.bound {
		cfg[id] = clone(c)
		tok[id] = h.tokens[id]
	}
	return cfg, tok
}
func (h *handler) runTelemetry(ctx context.Context) {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			h.mu.Lock()
			for id := range h.clients {
				h.dropClient(id)
			}
			h.mu.Unlock()
			return
		case <-t.C:
			h.publishTelemetry(ctx)
		}
	}
}
func (h *handler) publishTelemetry(ctx context.Context) {
	if h.info.MQTTBroker == "" {
		return
	}
	configs, tokens := h.snapshot()
	for id, cfg := range configs {
		if ctx.Err() != nil {
			return
		}
		serial64, err := strconv.ParseUint(value(cfg, "remote_id"), 10, 32)
		if err != nil || serial64 == 0 {
			continue
		}
		serial := uint32(serial64)
		h.mu.Lock()
		cursor, started := h.cursors[id]
		if !started {
			ac, err := parseConfig(cfg)
			if err != nil {
				h.mu.Unlock()
				continue
			}
			if ac.startCurrent {
				u, e := controller(ac)
				if e == nil {
					if ix, e := u.GetEventIndex(serial); e == nil {
						cursor = uint32(ix.Index)
					}
				}
			}
			h.cursors[id] = cursor
		}
		h.mu.Unlock()
		call, cancel := context.WithTimeout(ctx, 15*time.Second)
		metrics, next, events, err := Collect(call, cfg, serial, cursor)
		cancel()
		if err != nil {
			slog.Warn("door access read failed", "plugin", "uhppote-access", "device_id", id, "error", err)
			continue
		}
		h.mu.Lock()
		valid := sameConfig(h.bound[id], cfg)
		h.mu.Unlock()
		if !valid {
			continue
		}
		client := h.mqttClient(id, tokens[id])
		if client == nil {
			continue
		}
		if !h.publish(client, id, metrics) {
			continue
		}
		published := true
		publishedCursor := cursor
		for _, event := range events {
			if !h.publish(client, id, event) {
				published = false
				break
			}
			if n, ok := event["event_index"].(uint32); ok {
				publishedCursor = n
				h.mu.Lock()
				if sameConfig(h.bound[id], cfg) {
					h.cursors[id] = publishedCursor
				}
				h.mu.Unlock()
			}
		}
		if published && len(events) == 0 {
			h.mu.Lock()
			if sameConfig(h.bound[id], cfg) {
				h.cursors[id] = next
			}
			h.mu.Unlock()
		} else if published && publishedCursor < next {
			h.mu.Lock()
			if sameConfig(h.bound[id], cfg) {
				h.cursors[id] = next
			}
			h.mu.Unlock()
		}
	}
}
func (h *handler) publish(c mqtt.Client, deviceID string, data map[string]any) bool {
	payload, err := json.Marshal(data)
	if err != nil {
		return false
	}
	t := c.Publish("devices/telemetry", 1, false, payload)
	if !t.WaitTimeout(5*time.Second) || t.Error() != nil {
		return false
	}
	status := c.Publish("devices/status/"+deviceID, 1, false, []byte("1"))
	status.WaitTimeout(5 * time.Second)
	return true
}
func (h *handler) mqttClient(id, token string) mqtt.Client {
	h.mu.Lock()
	defer h.mu.Unlock()
	if token == "" || h.tokens[id] != token {
		return nil
	}
	if c := h.clients[id]; c != nil && c.IsConnected() {
		return c
	}
	h.dropClient(id)
	o := mqtt.NewClientOptions().AddBroker(h.info.MQTTBroker).SetClientID("uhppote-access-" + id).SetUsername(token).SetConnectTimeout(5 * time.Second).SetAutoReconnect(false)
	if p, ok := h.bound[id]["_tp_password"].(string); ok && p != "" {
		o.SetPassword(p)
	}
	c := mqtt.NewClient(o)
	t := c.Connect()
	if !t.WaitTimeout(6*time.Second) || t.Error() != nil {
		return nil
	}
	h.clients[id] = c
	return c
}

func value(m map[string]any, k string) string {
	if m == nil {
		return ""
	}
	s, _ := m[k].(string)
	return strings.TrimSpace(s)
}
func clone(m map[string]any) map[string]any {
	o := map[string]any{}
	for k, v := range m {
		o[k] = v
	}
	return o
}
func marshal(v any) string { b, _ := json.Marshal(v); return string(b) }
func sameConfig(a, b map[string]any) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}
func deviceNumber(source, id string) string {
	d := sha256.Sum256([]byte(marshal([]string{"uhppote-access", source, id})))
	return fmt.Sprintf("tp-%x", d[:14])
}
