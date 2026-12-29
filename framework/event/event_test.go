package event_test

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/mimis-s/mote/framework/event"
)

type acquired struct {
	event.TargetedEvent `event:"InventoryChanged"` // 重命名结构体后维持协议名称。
	event.Reliable                                 // 需要持久化。
	Count               int64                      `json:"count"` // 奖励数。
}

func TestDescriptorAndCodec(t *testing.T) {
	d, err := event.Describe[acquired]()
	if err != nil || d.Name != "InventoryChanged" || d.Scope != event.TargetedScope || !d.Reliable {
		t.Fatal(d, err)
	}
	input := acquired{Count: 1<<60 + 3}
	data, err := event.Encode(input)
	if err != nil || string(data) != `{"count":1152921504606846979}` {
		t.Fatal(string(data), err)
	}
	v, err := event.Decode[acquired](data)
	if err != nil || v != input {
		t.Fatal(v, err)
	}
	for _, bad := range []string{"null", "[]", `{"count":"bad"}`, "{"} {
		if _, err := event.Decode[acquired](json.RawMessage(bad)); err == nil {
			t.Fatal(bad)
		}
	}
}

func TestMessageRoute(t *testing.T) {
	d, err := event.Describe[acquired]()
	if err != nil {
		t.Fatal(err)
	}
	m := event.Message{ID: 1, PlayerID: 2, Name: d.Name, Data: json.RawMessage("{}")}
	if err := m.Validate(d); err != nil {
		t.Fatal(err)
	}
	for _, scope := range []event.Scope{event.GlobalScope, event.LocalScope} {
		if err := m.Validate(event.Type{Name: m.Name, Scope: scope}); !errors.Is(err, event.ErrInvalid) {
			t.Fatal(scope, err)
		}
	}
	for _, invalid := range []event.Message{
		{ID: 1, Name: d.Name, Data: m.Data},
		{ID: 1, PlayerID: 2, Name: "Other", Data: m.Data},
		{PlayerID: 2, Name: d.Name, Data: m.Data},
		{ID: 1, PlayerID: 2, Name: d.Name, Data: json.RawMessage("null")},
	} {
		if err := invalid.Validate(d); !errors.Is(err, event.ErrInvalid) {
			t.Fatal(invalid, err)
		}
	}
}

func TestRejectInvalidEvent(t *testing.T) {
	type local struct {
		event.LocalEvent // 本地不支持可靠标记。
		event.Reliable   // 冲突的标记。
	}
	type badName struct {
		event.GlobalEvent `event:"bad.>"` // 不允许注入通配符。
	}
	_, pointer := event.Describe[*acquired]()
	_, reliable := event.Describe[local]()
	_, wildcard := event.Describe[badName]()
	for _, err := range []error{pointer, reliable, wildcard} {
		if !errors.Is(err, event.ErrInvalid) {
			t.Fatal(err)
		}
	}
}
