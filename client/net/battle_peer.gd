extends RefCounted

# 与 kcp-go 无加密、无 FEC 模式互通。每个客户端上行帧小于 MSS，下行按序拼接后按长度切帧。
const Codec := preload("res://net/game_codec.gd")
const PUSH := 81
const ACK := 82
const ASK := 83
const TELL := 84
const HEADER := 24
const WINDOW := 64
const MAX_FRAME := 65536

var _udp: PacketPeerUDP  # 每次换票使用独立的 UDP 会话。
var _conv := 0  # 随机会话号。
var _send_seq := 0  # KCP 发送序号，和移动序号分开。
var _recv_seq := 0  # 尚未连续收到的首个分片。
var _unacked := {}  # 未确认的上行包及下次重传时间。
var _pending := {}  # 接收窗口中乱序到达的分片。
var _stream := PackedByteArray()  # 尚未拼成完整 Protobuf 帧的字节。
var _window := WINDOW  # 对端剩余接收窗口。
var _probe_at := 0  # 零窗口探测时间。
var _deadline := 0  # 首帧或下一次有效快照的截止时间。
var _seq := 0  # 本次连接内的移动序号。
var _next_move := 0  # 限制移动频率，静止时只发保活。
var _direction := Vector2.ZERO  # 用于检测松键并立即发送停止指令。
var _joined := false  # 收到房间快照后才允许移动。
var failed := false  # 由上层通过外围重新申请入场凭证。


func open(endpoint: String, ticket: PackedByteArray) -> bool:
	var split := endpoint.rfind(":")
	if split < 1 or ticket.size() != 32:
		return false
	var host := endpoint.left(split).trim_prefix("[").trim_suffix("]")
	var port := endpoint.substr(split + 1).to_int()
	_udp = PacketPeerUDP.new()
	if port < 1 or port > 65535 or _udp.connect_to_host(host, port) != OK:
		return false
	_conv = Crypto.new().generate_random_bytes(4).decode_u32(0)
	var now := Time.get_ticks_msec()
	_deadline = now + 3500
	_push(Codec.ticket(ticket), now)
	return not failed


func close() -> void:
	if _udp != null:
		_udp.close()
		_udp = null
	_unacked.clear()
	_pending.clear()
	_stream.clear()


func _packet(command: int, sn: int, stamp: int, payload := PackedByteArray()) -> void:
	var packet := PackedByteArray()
	packet.resize(HEADER)
	# KCP 头使用小端序。业务帧的长度前缀独立采用大端序。
	packet.encode_u32(0, _conv)
	packet[4] = command
	packet.encode_u16(6, WINDOW - _pending.size())
	packet.encode_u32(8, stamp & 0xffffffff)
	packet.encode_u32(12, sn)
	packet.encode_u32(16, _recv_seq)
	packet.encode_u32(20, payload.size())
	packet.append_array(payload)
	if _udp.put_packet(packet) != OK:
		failed = true


func _push(body: PackedByteArray, now: int) -> void:
	var data := PackedByteArray([0, 0, 0, body.size()])
	data.append_array(body)
	_unacked[_send_seq] = {"data": data, "retry": now + 160, "delay": 160}
	_packet(PUSH, _send_seq, now, data)
	_send_seq += 1


func _input(packet: PackedByteArray) -> void:
	var at := 0
	while at + HEADER <= packet.size():
		var cmd := packet[at + 4]
		var length := packet.decode_u32(at + 20)
		if packet.decode_u32(at) != _conv or at + HEADER + length > packet.size():
			return
		if cmd not in [PUSH, ACK, ASK, TELL]:
			return
		var stamp := packet.decode_u32(at + 8)
		var sn := packet.decode_u32(at + 12)
		var una := packet.decode_u32(at + 16)
		_window = packet.decode_u16(at + 6)
		at += HEADER
		for sent in _unacked.keys():
			if sent < una or (cmd == ACK and sent == sn):
				_unacked.erase(sent)
		if cmd == PUSH and sn < _recv_seq + WINDOW:
			if sn >= _recv_seq and not _pending.has(sn):
				_pending[sn] = packet.slice(at, at + length)
			while _pending.has(_recv_seq):
				_stream.append_array(_pending[_recv_seq])
				_pending.erase(_recv_seq)
				_recv_seq += 1
				if _stream.size() > MAX_FRAME * 2:
					failed = true
					return
			# 即便是重复包也要确认，避免对端因 ACK 丢失持续重传。
			_packet(ACK, sn, stamp)
		elif cmd == ASK:
			_packet(TELL, 0, 0)
		at += length


func _frames(now: int) -> Dictionary:
	var latest := {}
	while _stream.size() >= 4:
		var size := (_stream[0] << 24) | (_stream[1] << 16) | (_stream[2] << 8) | _stream[3]
		if size <= 0 or size > MAX_FRAME:
			failed = true
			return {}
		if _stream.size() < size + 4:
			break
		latest = Codec.snapshot(_stream.slice(4, size + 4))
		_stream = _stream.slice(size + 4)
		if latest.is_empty():
			failed = true
			return {}
		_deadline = now + 3500
		_joined = true
	return latest


func poll(direction: Vector2) -> Dictionary:
	var now := Time.get_ticks_msec()
	if _udp == null or failed:
		failed = true
		return {}
	for i in 128:
		if _udp.get_available_packet_count() == 0:
			break
		_input(_udp.get_packet())
		if failed:
			return {}
	var latest := _frames(now)
	if failed or now >= _deadline:
		failed = true
		return {}
	for sn in _unacked:
		var sent: Dictionary = _unacked[sn]
		if now >= sent.retry:
			_packet(PUSH, sn, now, sent.data)
			sent.delay = mini(640, sent.delay * 2)
			sent.retry = now + sent.delay
	if _window == 0 and now >= _probe_at:
		_packet(ASK, 0, 0)
		_probe_at = now + 500
	if _joined and _unacked.size() < mini(WINDOW, _window) and (now >= _next_move or direction != _direction):
		if direction == Vector2.ZERO and _direction == Vector2.ZERO:
			_push(PackedByteArray(), now)
		else:
			_seq += 1
			_push(Codec.movement(_seq, direction), now)
		_direction = direction
		_next_move = now + (2000 if direction == Vector2.ZERO else 100)
	return latest
