package gateway

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/gorilla/websocket"
	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/uid"
	"github.com/mimis-s/mote/server/internal/gen/actorpb"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
	"google.golang.org/protobuf/proto"
)

type packet struct {
	kind int    // 二进制消息或 Ping 控制帧。
	data []byte // 本帧的原始载荷。
}

// 读协程只负责解帧。连接主循环串行处理心跳、请求和收件箱唤醒，独占所有数据帧写入。
func readPackets(conn *websocket.Conn, packets chan<- packet, stop <-chan struct{}, log *slog.Logger) {
	defer close(packets)
	send := func(kind int, data []byte) error {
		select {
		case packets <- packet{kind: kind, data: data}:
			return nil
		case <-stop:
			return context.Canceled
		}
	}
	conn.SetReadLimit(4096)
	conn.SetPingHandler(func(data string) error { return send(websocket.PingMessage, []byte(data)) })
	for {
		kind, data, err := conn.ReadMessage()
		if err != nil {
			log.Debug("WebSocket 读取结束", "error", err)
			return
		}
		if send(kind, data) != nil {
			return
		}
	}
}

// 仅由连接主循环读写。未收到匹配回执时暂停读取，其他业务请求仍可继续。
type noticeStream struct {
	pending int64       // 当前连接已发送、尚未确认的事件编号。
	timer   *time.Timer // 回执超时后关闭连接，等待重连补发。
}

func (n *noticeStream) clear() {
	if n.timer != nil {
		n.timer.Stop()
		n.timer = nil
	}
	n.pending = 0
}

// 只有首次唤醒或收到匹配回执后才推进一次。
func (n *noticeStream) advance(s *Server, b *binding, log *slog.Logger) bool {
	confirmed := n.pending
	n.clear()
	next, err := s.pushNext(b, confirmed, log)
	if err != nil {
		if b.replaced.Load() {
			return true
		}
		log.Warn("通知收发失败，未确认的消息将在重连后补发", "event_id", confirmed, "error", err)
		return false
	}
	if next != 0 {
		n.pending = next
		n.timer = time.NewTimer(30 * time.Second)
	}
	return true
}

// 在读取业务帧的间隙处理推送与心跳。没有通知时不轮询收件箱。
func (s *Server) nextPacket(conn *websocket.Conn, packets <-chan packet, idle *time.Timer, b *binding, notices *noticeStream, log *slog.Logger) (packet, bool) {
	for {
		var wake <-chan struct{}
		var ready <-chan string
		var timeout <-chan time.Time
		if b != nil && !b.replaced.Load() {
			ready = b.ready
			if notices.timer == nil {
				wake = b.wake
			} else {
				timeout = notices.timer.C
			}
		}
		select {
		case <-s.ctx.Done():
			return packet{}, false
		case <-idle.C:
			return packet{}, false
		case <-timeout:
			log.Warn("通知回执超时", "event_id", notices.pending)
			return packet{}, false
		case mid := <-ready:
			ctx, cancel := context.WithTimeout(s.ctx, 3*time.Second)
			current, err := s.owners.current(ctx, b)
			cancel()
			if err != nil || !current {
				return packet{}, false
			}
			data, err := proto.Marshal(&gamepb.RespEnvelope{Version: version, Body: &gamepb.RespEnvelope_MatchReady{MatchReady: &gamepb.RespMatchReady{MatchId: mid}}})
			if err != nil {
				return packet{}, false
			}
			_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
			if conn.WriteMessage(websocket.BinaryMessage, data) != nil {
				return packet{}, false
			}
			log.Info("推送匹配成功", "match_id", mid, "bytes", len(data))
		case <-wake:
			if !notices.advance(s, b, log) {
				return packet{}, false
			}
		case p, ok := <-packets:
			if !ok {
				return packet{}, false
			}
			if b != nil && b.replaced.Load() {
				continue
			}
			if p.kind == websocket.PingMessage {
				if b != nil {
					ctx, cancel := context.WithTimeout(s.ctx, 3*time.Second)
					current, err := s.owners.current(ctx, b)
					cancel()
					if err != nil {
						log.Warn("心跳校验失败", "error", err)
						return packet{}, false
					}
					if !current {
						b.kick()
						continue
					}
				}
				if conn.WriteControl(websocket.PongMessage, p.data, time.Now().Add(time.Second)) != nil {
					return packet{}, false
				}
				if b == nil {
					continue // 未登录心跳不延长登录窗口。
				}
			}
			if !idle.Stop() {
				<-idle.C
			}
			idle.Reset(readTimeout)
			if p.kind != websocket.PingMessage {
				return p, true
			}
		}
	}
}

// 每个连接只允许一条通知在途。回执和下一次读取共用一次 Player 调用。
func (s *Server) pushNext(b *binding, confirmed int64, log *slog.Logger) (int64, error) {
	requestID, err := uid.New()
	if err != nil {
		return 0, err
	}
	ref := actor.Ref{Kind: SessionKind, ID: b.id}
	req := actor.Request{Self: ref, Origin: ref, RequestID: int64(requestID)}
	var result *actorpb.RespNextNotice
	err = s.runSession(req, b, func(_ *Session, c actor.Context) error {
		var e error
		result, e = actorpb.NewPlayerRef(b.id).NextNotice(c, &actorpb.ReqNextNotice{ConfirmedId: confirmed})
		return e
	})
	n := result.GetNotice()
	if err != nil || n == nil || b.replaced.Load() {
		return 0, err
	}
	id, err := strconv.ParseInt(n.EventId, 10, 64)
	if err != nil || id <= 0 {
		return 0, actor.ErrInvalidRequest
	}
	data, err := proto.Marshal(&gamepb.RespEnvelope{Version: version, Body: &gamepb.RespEnvelope_Notice{Notice: n}})
	if err != nil {
		return 0, err
	}
	// 慢连接不会占用玩家邮箱或跨网关锁。写失败时原文仍在收件箱中。
	_ = b.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err := b.conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
		return 0, err
	}
	log.Debug("发送下行", "protocol", "RespNotice", "event_id", id, "request_id", int64(requestID), "bytes", len(data))
	return id, nil
}
