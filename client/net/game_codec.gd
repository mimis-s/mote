extends RefCounted

# 仅实现 proto/mote/public/v1/ 下 req.proto 和 resp.proto 当前使用的正整数、字符串和嵌套消息。
const VERSION := 1
const PROFILE := 20
const CHALLENGE := 21
const LOGIN := 22
const LOGOUT := 23
const NOTICE := 24
const ERROR := 30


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


class Reader:
	var data: PackedByteArray  # 当前消息的字节范围。
	var offset := 0  # 下一个未读字节。

	func _init(bytes: PackedByteArray) -> void:
		data = bytes

	func uint32() -> int:
		var partial := 0
		for shift in range(0, 35, 7):
			if offset == data.size():
				return -1
			var b := data[offset]
			offset += 1
			if shift == 28 and b > 15:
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
		var tag := r.uint32()
		if tag < 8:
			return {}
		var field := tag >> 3
		var wire := tag & 7
		if schema.has(field) and schema[field] != wire:
			return {}
		var value: Variant
		if wire == 0:
			value = r.uint32()
			if value < 0:
				return {}
		else:
			var length := -1
			match wire:
				1: length = 8
				2: length = r.uint32()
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
	var msg := _fields(data, {1: 0, 2: 0, 3: 2, PROFILE: 2, CHALLENGE: 2, LOGOUT: 2, NOTICE: 2, ERROR: 2})
	if not msg.has(1) or msg[1][0] != VERSION:
		return {}
	if msg.has(NOTICE):
		# proto3 默认省略为零的 ack。推送不能与其他响应或登录代次混用。
		if msg.get(2, [0])[0] != 0 or msg.size() != (3 if msg.has(2) else 2):
			return {}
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
