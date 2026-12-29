package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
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
	info         sdk.ConnectorInfo
	mu           sync.RWMutex
	controlMu    sync.Mutex
	bound        map[string]map[string]any
	tokens       map[string]string
	clients      map[string]mqtt.Client
	cursors      map[string]uint32
	seenCommands map[string]struct{}
	reconcile    chan struct{}
}

func newHandler(info sdk.ConnectorInfo) *handler {
	return &handler{info: info, bound: map[string]map[string]any{}, tokens: map[string]string{}, clients: map[string]mqtt.Client{}, cursors: map[string]uint32{}, seenCommands: map[string]struct{}{}, reconcile: make(chan struct{}, 1)}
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
	h.controlMu.Lock()
	defer h.controlMu.Unlock()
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
	h.controlMu.Lock()
	defer h.controlMu.Unlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	if !sameConfig(h.bound[req.DeviceID], req.DeviceConfig) {
		h.dropClient(req.DeviceID)
		delete(h.cursors, req.DeviceID)
	}
	h.bound[req.DeviceID] = clone(req.DeviceConfig)
	return nil
}
func (h *handler) OnDeviceDelete(_ context.Context, req sdk.DeviceDeleteRequest) error {
	h.controlMu.Lock()
	defer h.controlMu.Unlock()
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
	o := mqtt.NewClientOptions().AddBroker(h.info.MQTTBroker).SetClientID("uhppote-access-" + id).SetUsername(token).SetConnectTimeout(5 * time.Second).SetAutoReconnect(false).SetCleanSession(true)
	if p, ok := h.bound[id]["_tp_password"].(string); ok && p != "" {
		o.SetPassword(p)
	}
	c := mqtt.NewClient(o)
	t := c.Connect()
	if !t.WaitTimeout(6*time.Second) || t.Error() != nil {
		return nil
	}
	cfg := clone(h.bound[id])
	if h.info.ServiceIdentifier == "uhppote-access" && boolConfig(cfg["allow_remote_open"]) {
		deviceNumber := value(cfg, "device_number")
		if deviceNumber == "" {
			c.Disconnect(250)
			return nil
		}
		topic := fmt.Sprintf("plugin/%s/devices/command/%s/+", h.info.ServiceIdentifier, deviceNumber)
		t = c.Subscribe(topic, 1, func(client mqtt.Client, msg mqtt.Message) { h.handleMQTTCommand(id, token, topic, msg) })
		if !t.WaitTimeout(5*time.Second) || t.Error() != nil {
			c.Disconnect(250)
			return nil
		}
	}
	h.clients[id] = c
	return c
}

func boolConfig(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case string:
		return strings.EqualFold(strings.TrimSpace(x), "true")
	}
	return false
}

type wireCommand struct {
	Method string                     `json:"method"`
	Params map[string]json.RawMessage `json:"params"`
}
type commandAck struct {
	Result  int    `json:"result"`
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (h *handler) handleMQTTCommand(deviceID, token, topicPrefix string, msg mqtt.Message) {
	parts := strings.Split(msg.Topic(), "/")
	messageID := parts[len(parts)-1]
	if !validMessageID(messageID) {
		return
	}
	ack := func(code int, message string) {
		payload, _ := json.Marshal(commandAck{Result: code, Code: code, Message: message})
		client := h.mqttClientForAck(deviceID, token)
		if client == nil {
			return
		}
		t := client.Publish("devices/command/response/"+messageID, 1, false, payload)
		t.WaitTimeout(5 * time.Second)
	}
	if msg.Retained() {
		ack(1, "retained commands are rejected")
		return
	}
	base := strings.TrimSuffix(topicPrefix, "+")
	if !strings.HasPrefix(msg.Topic(), base) || strings.Contains(strings.TrimPrefix(msg.Topic(), base), "/") {
		ack(1, "command topic does not match binding")
		return
	}
	h.mu.Lock()
	cfg := clone(h.bound[deviceID])
	allowed := h.info.ServiceIdentifier == "uhppote-access" && boolConfig(cfg["allow_remote_open"]) && h.tokens[deviceID] == token && value(cfg, "device_number") != ""
	key := deviceID + "\x00" + messageID
	if _, exists := h.seenCommands[key]; exists {
		h.mu.Unlock()
		ack(1, "duplicate message_id")
		return
	}
	if len(h.seenCommands) >= 4096 {
		h.mu.Unlock()
		ack(1, "command deduplication capacity reached")
		return
	}
	h.seenCommands[key] = struct{}{}
	h.mu.Unlock()
	if !allowed {
		ack(1, "remote control is not authorized for this bound device")
		return
	}
	decoder := json.NewDecoder(strings.NewReader(string(msg.Payload())))
	decoder.DisallowUnknownFields()
	var command wireCommand
	if err := decoder.Decode(&command); err != nil {
		ack(1, "invalid command payload")
		return
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		ack(1, "multiple JSON values are rejected")
		return
	}
	serial64, err := strconv.ParseUint(value(cfg, "remote_id"), 10, 32)
	if err != nil || serial64 == 0 {
		ack(1, "bound controller identifier is invalid")
		return
	}
	serial := uint32(serial64)
	switch command.Method {
	case "get_status":
		if len(command.Params) != 0 {
			ack(1, "get_status takes no parameters")
			return
		}
		readings, err := readControllerStatus(context.Background(), cfg, serial)
		if err != nil {
			ack(1, "status readback failed")
			return
		}
		client := h.mqttClient(deviceID, token)
		if client == nil || !h.publish(client, deviceID, readings) {
			ack(1, "status telemetry publish was not confirmed")
			return
		}
		ack(0, "controller status read and published")
	case "open_door":
		h.controlMu.Lock()
		defer h.controlMu.Unlock()
		h.mu.RLock()
		stillAuthorized := sameConfig(h.bound[deviceID], cfg) && h.tokens[deviceID] == token && boolConfig(h.bound[deviceID]["allow_remote_open"])
		h.mu.RUnlock()
		if !stillAuthorized {
			ack(1, "binding authorization changed before command execution")
			return
		}
		var params struct {
			Door int `json:"door"`
		}
		if len(command.Params) != 1 || command.Params["door"] == nil {
			ack(1, "open_door requires only params.door")
			return
		}
		if err := json.Unmarshal(command.Params["door"], &params.Door); err != nil || params.Door < 1 || params.Door > 4 {
			ack(1, "door must be an integer from 1 to 4")
			return
		}
		ac, err := parseConfig(cfg)
		if err != nil {
			ack(1, "access-point configuration is invalid")
			return
		}
		u, err := controller(ac)
		if err != nil {
			ack(1, "controller transport is unavailable")
			return
		}
		result, err := u.OpenDoor(serial, uint8(params.Door))
		if err != nil || result == nil || !result.Succeeded {
			ack(1, "controller did not confirm the open-door request")
			return
		}
		readings, err := readControllerStatus(context.Background(), cfg, serial)
		if err != nil {
			ack(1, "open-door response received but independent status readback failed")
			return
		}
		readings["last_command"] = "open_door"
		readings["last_command_door"] = params.Door
		readings["controller_command_accepted"] = true
		client := h.mqttClient(deviceID, token)
		if client == nil || !h.publish(client, deviceID, readings) {
			ack(1, "open-door response received but status telemetry publish was not confirmed")
			return
		}
		ack(0, "controller accepted open-door request and independent status was published; physical door movement is not confirmed")
	default:
		ack(1, "unsupported command method")
	}
}

func (h *handler) mqttClientForAck(id, token string) mqtt.Client {
	h.mu.RLock()
	c := h.clients[id]
	valid := h.tokens[id] == token
	h.mu.RUnlock()
	if valid && c != nil && c.IsConnected() {
		return c
	}
	return h.mqttClient(id, token)
}
func validMessageID(s string) bool {
	if len(s) < 1 || len(s) > 128 {
		return false
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_') {
			return false
		}
	}
	return true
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
