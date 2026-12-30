extends RefCounted

# 对应 proto/mote/public/v1/ 的 WebSocket 信封和独立 KCP 战斗消息。
const VERSION := 1
const PROFILE := 20
const CHALLENGE := 21
const LOGIN := 22
const LOGOUT := 23
const NOTICE := 24
const MATCH := 25
const MATCH_INFO := 26
const MATCH_READY := 27
const ERROR := 30
enum Action { JOIN = 1, CANCEL = 2, LEAVE = 4 }
enum Phase { IDLE, QUEUED, PLAYING, FINISHED }


static func _uint(value: int) -> PackedByteArray:
	var data := PackedByteArray()
	while value >= 128:
		data.append((value & 127) | 128)
		value >>= 7
	data.append(value)
	return data


static func _envelope(seq: int, field: int, body: PackedByteArray) -> PackedByteArray:
	var data := PackedByteArray([8, VERSION, 16])
	data.append_array(_uint(seq))
	data.append_array(_uint((field << 3) | 2))
	data.append_array(_uint(body.size()))
	data.append_array(body)
	return data


static func challenge(seq: int, stage: int) -> PackedByteArray:
	if seq < 1 or seq > 0xffffffff or stage < 1 or stage > 3:
		return PackedByteArray()
	return _envelope(seq, CHALLENGE, PackedByteArray([8, stage]))


static func login(seq: int, account: String, epoch := "") -> PackedByteArray:
	var name_bytes := account.to_utf8_buffer()
	var body := PackedByteArray([10])
	body.append_array(_uint(name_bytes.size()))
	body.append_array(name_bytes)
	if not epoch.is_empty():
		var value := epoch.to_utf8_buffer()
		body.append(34)  # ReqLogin.session_epoch，字段 4。
		body.append_array(_uint(value.size()))
		body.append_array(value)
	return _envelope(seq, LOGIN, body)


static func logout(seq: int) -> PackedByteArray:
	return _envelope(seq, LOGOUT, PackedByteArray())


static func notice_ack(event_id: String) -> PackedByteArray:
	var value := event_id.to_utf8_buffer()
	var body := PackedByteArray([10, value.size()])
	body.append_array(value)
	return _envelope(0, NOTICE, body)


static func match_request(seq: int, action: int, mode: int, room: String) -> PackedByteArray:
	var body := PackedByteArray([8, action])
	if action == Action.JOIN:
		body.append_array(PackedByteArray([16, mode]))
	else:
		var id := room.to_ascii_buffer()
		body.append_array(PackedByteArray([26, id.size()]))
		body.append_array(id)
	return _envelope(seq, MATCH, body)


static func get_match(seq: int) -> PackedByteArray:
	return _envelope(seq, MATCH_INFO, PackedByteArray())


static func ticket(value: PackedByteArray) -> PackedByteArray:
	return PackedByteArray([10, 32]) + value


static func movement(seq: int, direction: Vector2) -> PackedByteArray:
	var data := PackedByteArray([16]) + _uint(seq)
	var axes := Vector2i((direction.limit_length() * 100).round())
	for i in 2:
		var n := axes[i]
		if n != 0:
			data.append(24 + i * 8)
			# Protobuf sint32 使用 ZigZag 编码，负方向不能直接按无符号数发送。
			data.append_array(_uint((n << 1) ^ (n >> 31)))
	return data


class Reader:
	var data: PackedByteArray  # 当前消息的字节范围。
	var offset := 0  # 下一个未读字节。

	func _init(bytes: PackedByteArray) -> void:
		data = bytes

	func uint(bits := 32) -> int:
		var partial := 0
		for shift in range(0, bits, 7):
			if offset == data.size():
				return -1
			var b := data[offset]
			offset += 1
			if bits - shift <= 7 and b >= (1 << (bits - shift)):
				return -1
			if b < 128:
				return (b << shift) | partial
			partial |= (b & 127) << shift
		return -1


# 只保留调用方关心的字段，按接收顺序收集指定的重复字段。
static func _fields(data: PackedByteArray, schema: Dictionary, repeated := 0) -> Dictionary:
	var r := Reader.new(data)
	var values := {}
	while r.offset < data.size():
		var tag := r.uint()
		if tag < 8:
			return {}
		var field := tag >> 3
		var wire := tag & 7
		if schema.has(field) and schema[field] != wire:
			return {}
		var value: Variant
		if wire == 0:
			# RespGetMatch.started_at_ms 是正 int64，保留毫秒精度。
			value = r.uint(63)
			if value < 0:
				return {}
		else:
			var length := -1
			match wire:
				1: length = 8
				2: length = r.uint()
				5: length = 4
			if length < 0 or length > data.size() - r.offset:
				return {}
			if schema.has(field):
				value = data.slice(r.offset, r.offset + length)
			r.offset += length
		if schema.has(field):
			if field != repeated and values.has(field):
				return {}
			if not values.has(field):
				values[field] = []
			values[field].append(value)
	return values


static func _text(fields: Dictionary, key: int) -> String:
	if not fields.has(key):
		return ""
	return fields[key][0].get_string_from_utf8()


static func response(data: PackedByteArray) -> Dictionary:
	var msg := _fields(data, {1: 0, 2: 0, 3: 2, PROFILE: 2, CHALLENGE: 2, LOGOUT: 2, NOTICE: 2,
		MATCH: 2, MATCH_INFO: 2, MATCH_READY: 2, ERROR: 2})
	if not msg.has(1) or msg[1][0] != VERSION:
		return {}
	if msg.has(NOTICE) or msg.has(MATCH_READY):
		# proto3 默认省略为零的 ack。推送不能与其他响应或登录代次混用。
		if msg.get(2, [0])[0] != 0 or msg.size() != (3 if msg.has(2) else 2):
			return {}
		if msg.has(MATCH_READY):
			var id := _text(_fields(msg[MATCH_READY][0], {1: 2}), 1)
			return {"ready_id": id} if _valid_id(id) else {}
		var notice := _fields(msg[NOTICE][0], {1: 2, 2: 2})
		var event_id := _text(notice, 1)
		var text := _text(notice, 2)
		if event_id.length() > 19 or event_id.to_int() <= 0 or str(event_id.to_int()) != event_id:
			return {}
		if text.is_empty() or notice[2][0].size() > 4096:
			return {}
		return {"event_id": event_id, "text": text}
	if msg.has(PROFILE) != msg.has(3):
		return {}
	var expected := 4 if msg.has(PROFILE) else 3
	if msg.size() != expected or not msg.has(2):
		return {}
	var ack: int = msg[2][0]
	if msg.has(MATCH):
		var status := _status(msg[MATCH][0])
		return {"ack": ack, "status": status} if not status.is_empty() else {}
	if msg.has(MATCH_INFO):
		var info := _fields(msg[MATCH_INFO][0], {1: 2, 2: 2, 3: 2, 4: 0, 5: 0})
		if not info.has(1):
			return {}
		var status := _status(info[1][0])
		if status.is_empty():
			return {}
		if status.phase == Phase.IDLE:
			return {"ack": ack, "info": status}
		if status.phase != Phase.PLAYING or _text(info, 2).is_empty() or not info.has(3) or info[3][0].size() != 32:
			return {}
		status.merge({"endpoint": _text(info, 2), "ticket": info[3][0],
			"started_ms": info.get(4, [0])[0], "seed": info.get(5, [0])[0]})
		return {"ack": ack, "info": status}
	if msg.has(ERROR):
		var code := _text(_fields(msg[ERROR][0], {1: 2}), 1)
		return {"ack": ack, "error": code} if not code.is_empty() else {}
	if msg.has(LOGOUT):
		return {"ack": ack, "logged_out": true} if msg[LOGOUT][0].is_empty() else {}
	if msg.has(PROFILE):
		var epoch := _text(msg, 3)
		if epoch.length() != 32 or not epoch.is_valid_hex_number():
			return {}
		var profile := _fields(msg[PROFILE][0], {1: 2, 2: 0, 3: 2})
		if _text(profile, 1).is_empty() or not profile.has(2) or _text(profile, 3).is_empty():
			return {}
		return {"ack": ack, "player_id": _text(profile, 1), "attack": profile[2][0],
			"account": _text(profile, 3), "session_epoch": epoch}
	if not msg.has(CHALLENGE):
		return {}
	var battle := _fields(msg[CHALLENGE][0], {1: 2, 2: 0, 3: 0, 4: 2}, 4)
	if _text(battle, 1).is_empty() or not battle.has(2) or not battle.has(4):
		return {}
	var rounds: Array[Vector2i] = []
	for raw in battle[4]:
		var hp := _fields(raw, {1: 0, 2: 0})
		if hp.is_empty():
			return {}
		# proto3 会省略值为 0 的血量以及值为 false 的胜负标记。
		rounds.append(Vector2i(hp.get(1, [0])[0], hp.get(2, [0])[0]))
	return {"ack": ack, "battle_id": _text(battle, 1), "stage": battle[2][0],
		"won": battle.get(3, [0])[0] == 1, "rounds": rounds}


static func _valid_id(id: String) -> bool:
	return id.length() <= 19 and id.to_int() > 0 and str(id.to_int()) == id


static func _status(data: PackedByteArray) -> Dictionary:
	if data.is_empty():
		return {"phase": Phase.IDLE}
	var f := _fields(data, {1: 2, 2: 0, 3: 0, 4: 0, 5: 0, 6: 0})
	var id := _text(f, 1)
	if not _valid_id(id) or not f.has(2) or not f.has(3) or not f.has(4):
		return {}
	if f[2][0] not in [1, 2] or f[3][0] not in [Phase.QUEUED, Phase.PLAYING, Phase.FINISHED]:
		return {}
	return {"id": id, "mode": f[2][0], "phase": f[3][0], "humans": f[4][0],
		"bots": f.get(5, [0])[0], "remaining_ms": f.get(6, [0])[0]}


static func snapshot(data: PackedByteArray) -> Dictionary:
	var f := _fields(data, {1: 2, 2: 0, 3: 0, 4: 0, 5: 0, 6: 0, 7: 2, 8: 2}, 7)
	if not f.has(1) or not f.has(5) or f[5][0] <= 0 or not f.has(7) or f[7].size() > 60:
		return {}
	var status := _status(f[1][0])
	if status.get("phase") not in [Phase.PLAYING, Phase.FINISHED]:
		return {}
	var fighters := {}
	for item in f[7]:
		var unit := _fields(item, {1: 2, 2: 0, 3: 0, 4: 0, 5: 0})
		var id := _text(unit, 1)
		if id.is_empty() or fighters.has(id):
			return {}
		fighters[id] = {"bot": unit.get(2, [0])[0] == 1, "hp": unit.get(5, [0])[0],
			"pos": Vector2(unit.get(3, [0])[0], unit.get(4, [0])[0])}
	return {"status": status, "tick": f.get(2, [0])[0], "ack": f.get(3, [0])[0],
		"seed": f.get(4, [0])[0], "size": f[5][0], "radius": f.get(6, [0])[0],
		"fighters": fighters, "winner": _text(f, 8)}
