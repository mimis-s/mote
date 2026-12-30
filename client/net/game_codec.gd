extends RefCounted

# 仅实现 proto/mote/public/v1/game.proto 当前使用的正整数、字符串和嵌套消息。
const VERSION := 1
const LOGIN := 20
const CHALLENGE := 21
const ERROR := 30


static func _uint(value: int) -> PackedByteArray:
	var data := PackedByteArray()
	while value >= 128:
		data.append((value & 127) | 128)
		value >>= 7
	data.append(value)
	return data


# 关卡 0 表示游客登录。空的 GuestLogin 也要写入 oneof 的字段和长度。
static func request(seq: int, stage: int) -> PackedByteArray:
	if seq < 1 or seq > 0xffffffff or stage < 0 or stage > 3:
		return PackedByteArray()
	var data := PackedByteArray([8, VERSION, 16])
	data.append_array(_uint(seq))
	var field := LOGIN if stage == 0 else CHALLENGE
	data.append_array(_uint((field << 3) | 2))
	if stage == 0:
		data.append(0)
	else:
		data.append_array(PackedByteArray([2, 8, stage]))
	return data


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
	var msg := _fields(data, {1: 0, 2: 0, LOGIN: 2, CHALLENGE: 2, ERROR: 2})
	if msg.size() != 3 or not msg.has(1) or not msg.has(2) or msg[1][0] != VERSION:
		return {}
	var ack: int = msg[2][0]
	if msg.has(ERROR):
		var code := _text(_fields(msg[ERROR][0], {1: 2}), 1)
		return {"ack": ack, "error": code} if not code.is_empty() else {}
	if msg.has(LOGIN):
		var profile := _fields(msg[LOGIN][0], {1: 2, 2: 0})
		if _text(profile, 1).is_empty() or not profile.has(2):
			return {}
		return {"ack": ack, "player_id": _text(profile, 1), "attack": profile[2][0]}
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
