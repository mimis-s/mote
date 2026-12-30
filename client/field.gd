extends Control

# 大厅与实时地图沿用试炼角色的像素色板。战斗画面只插值两次已收到的权威位置。
const Art := preload("res://arena.gd")
const INK := Color("0c1a26")
const GOLD := Color("ffcb77")
const MINT := Color("78ebca")
const PAPER := Color("f4f2dc")
const CENTER := Vector2(576, 306)
const SCALE := Vector2(0.16, 0.12)  # 厘米映射到屏幕，压缩纵深。

@onready var font: Font = $"../../Brand".get_theme_font("font")
var mode := 1
var active := false
var _frame := {}
var _from := {}
var _player := ""
var _elapsed := 0.0
var _time := 0.0
var _alive := 0


func clear() -> void:
	_frame = {}
	_from = {}
	_player = ""


func update_frame(frame: Dictionary, id: String) -> void:
	_from = _frame.get("fighters", {})
	_frame = frame
	_player = id
	_elapsed = 0.0
	_alive = 0
	for unit in frame.fighters.values():
		if unit.hp > 0:
			_alive += 1


func _process(delta: float) -> void:
	if is_visible_in_tree():
		_elapsed += delta
		_time += delta
		queue_redraw()


func _box(x: float, y: float, w: float, h: float, color: Color) -> void:
	draw_rect(Rect2(roundf(x), roundf(y), w, h), color)


func _text(x: int, y: int, value: String, px: int, color: Color, width := -1) -> void:
	draw_string(font, Vector2(x, y), value, HORIZONTAL_ALIGNMENT_LEFT if width < 0 else HORIZONTAL_ALIGNMENT_CENTER, width, px, color)


func _traveler(at: Vector2, scale_px: int, scarf: Color, moving: bool) -> void:
	var lift := roundf(sin(_time * (14 if moving else 3)) * scale_px * 0.32)
	for y in Art.HERO.size():
		var row: String = Art.HERO[y]
		for x in row.length():
			var token := row[x]
			if token == ".":
				continue
			var offset := lift if y < 16 or moving else 0.0
			if token == "r" and x < 5:
				offset += sin(_time * 4 + x * 0.7) * scale_px * 0.65
			_box(at.x + (x - 9) * scale_px, at.y + (y - 19) * scale_px + offset, scale_px, scale_px,
				scarf if token == "r" else Art.INK[token])


func _draw() -> void:
	if active and not _frame.is_empty():
		_battle()
	else:
		_lobby()


func _lobby() -> void:
	# 前景覆盖原关卡地面，保留远景山林、夕阳和石柱。
	_box(0, 347, 700, 240, INK)
	for i in 87:
		var x := i * 8
		var top := 345 + roundi(absf(x - 335) * .13 + sin(i * .45) * 3)
		_box(x, 342, 8, 52, Color("173346"))
		_box(x, top, 8, 116, Color("142936"))
		_box(x, top, 8, 6, Color("567c66"))
		_box(x, top - (i % 5) * 2, 4, (i % 5) * 2 + 3, Color("a7ae68"))
		_box(x, top + 6, 8, 9 + i % 7, Color("294e49"))
		if i % 3 == 0:
			_box(x, top + 31 + 3 * (i % 5), 14, 5, Color("203e46"))
	for i in 5:
		_box(0, 397 + i * 20, 700, 40, Color("0c1a26", 0.2 + 0.2 * i))
	# 石台与篝火。
	for i in 4:
		_box(202 + i * 10, 365 - i * 8, 268 - i * 20, 8, [Color("17313d"), Color("355259"), Color("53716b"), Color("baba81")][i])
	_box(241, 334, 192, 7, Color("738963"))
	_box(270, 337, 132, 6, Color("293f40"))
	_traveler(Vector2(331, 337), 8, Color("d84d40") if mode == 1 else Color("2ab7a4"), false)
	for i in 38:
		var t := _time * .5 + i
		var p := Vector2(fposmod(i * 151 + t * 14, 670), 104 + fposmod(i * 123 - t * 36, 292))
		_box(p.x, p.y, 4, 4, Color("fff1a1", .48 + .4 * sin(t * 3)))
	for r in [57, 40, 26]:
		draw_circle(Vector2(516, 343), r + sin(_time * 7) * 2, Color("ffa84a19"))
	for i in 9:
		var h := 9 + (4 - absi(i - 4)) * 7 + roundi(sin(i + _time * 8) * 6)
		_box(494 + 5 * i, 357 - h, 5, h, Color("f47439"))
		_box(494 + 5 * i, 357 - h * .55, 5, h * .55, Color("ffe48a"))
	_box(485, 357, 62, 7, Color("613d36"))
	_box(496, 364, 40, 5, Color("372838"))
	_text(0, 438, "雾 松 营 地", 26, PAPER, 686)
	_box(186, 427, 52, 2, GOLD)
	_box(448, 427, 52, 2, GOLD)
	_box(687, 0, 465, 580, Color("102333"))
	_box(685, 0, 2, 580, Color("567378"))
	_box(733, 16, 43, 3, GOLD)


func _position(id: String) -> Vector2:
	var target: Vector2 = _frame.fighters[id].pos
	if not _from.has(id):
		return target
	var origin: Vector2 = _from[id].pos
	return origin.lerp(target, minf(1, _elapsed * 10))


func _pine(p: Vector2, n: int) -> void:
	_box(p.x - 12, p.y - 4, 46, 9, Color("22394266"))
	_box(p.x - 5, p.y - 25, 10, 25, Color("664538"))
	for tier in 3:
		var w := 30 - tier * 6 + n * 3
		for j in 5:
			var extent := w - j * 3
			_box(p.x - extent, p.y - 20 - tier * 15 - j * 5, extent * 2, 5, [Color("1b4443"), Color("256055"), Color("347661")][tier])
			_box(p.x - extent, p.y - 20 - tier * 15 - j * 5, extent, 5, [Color("2a5e50"), Color("378363"), Color("64a46c")][tier])


func _terrain(camera: Vector2) -> void:
	var tile := Vector2(124, 93)
	var base := (camera * SCALE / tile).floor()
	var seed_id: int = _frame.seed
	_box(0, 0, 1152, 580, Color("608957"))
	for y in range(-4, 5):
		for x in range(-6, 7):
			var cell := base + Vector2(x, y)
			var p := (CENTER + cell * tile - camera * SCALE).round()
			var code := hash(Vector3i(int(cell.x), int(cell.y), seed_id & 0x7fffffff)) & 0x7fffffff
			var shade := Color("68935b") if code % 4 == 1 else Color("557e50")
			_box(p.x, p.y, 124, 93, Color(shade, .45))
			_box(p.x + 10, p.y + 25, 46, 14, shade)
			_box(p.x + 61, p.y + 71, 36, 8, shade)
			for i in 5:
				var t := p + Vector2((code >> (i * 3)) % 113, (code >> (i * 4)) % 84)
				_box(t.x, t.y, 8, 3, Color("456e4d"))
				_box(t.x, t.y - 4, 3, 4, Color("ecce71") if (code + i) % 6 == 0 else Color("93b667"))
			if code % 5 == 0:
				_pine(p + Vector2(45 + code % 41, 57 + code % 30), code % 3)
			elif code % 7 == 0:
				_box(p.x + 34, p.y + 25, 35, 15, Color("425653"))
				_box(p.x + 39, p.y + 17, 23, 16, Color("81968a"))
				_box(p.x + 39, p.y + 17, 20, 5, Color("bac1a0"))
	var edge := CENTER - camera * SCALE
	var limit: Vector2 = edge + SCALE * _frame.size
	if edge.x > 0: _box(0, 0, edge.x, 580, INK)
	if edge.y > 0: _box(0, 0, 1152, edge.y, INK)
	if limit.x < 1152: _box(limit.x, 0, 1152 - limit.x, 580, INK)
	if limit.y < 580: _box(0, limit.y, 1152, 580 - limit.y, INK)


func _battle() -> void:
	var camera := _position(_player)
	_terrain(camera)
	var center: Vector2 = Vector2.ONE * _frame.size * 0.5
	var distance := camera.distance_to(center)
	if absf(distance - _frame.radius) < 6000 and _frame.radius > 0:
		draw_set_transform(CENTER + (center - camera) * SCALE, 0, Vector2(1, .75))
		draw_circle(Vector2.ZERO, _frame.radius * SCALE.x, MINT, false, 4, true)
		draw_set_transform(Vector2.ZERO)
	for id in _frame.fighters:
		var unit: Dictionary = _frame.fighters[id]
		var pos := CENTER + (_position(id) - camera) * SCALE
		if not Rect2(-60, -60, 1272, 730).has_point(pos):
			continue
		if unit.hp == 0:
			_box(pos.x - 8, pos.y, 16, 4, INK)
			_box(pos.x - 2, pos.y - 9, 4, 16, INK)
			continue
		var ink := GOLD if id == _player else Color("f88970") if unit.bot else MINT
		_box(pos.x - 19, pos.y - 2, 38, 6, Color("19393296"))
		_traveler(pos, 3, ink, _from.has(id) and _from[id].pos != unit.pos)
		_box(pos.x - 24, pos.y - 68, 48, 6, INK)
		_box(pos.x - 23, pos.y - 67, 46 * unit.hp / 100.0, 4, ink)
	if distance > _frame.radius:
		_box(0, 0, 1152, 580, Color("be373849"))
		_text(0, 61, "正在圈外掉血，向安全区移动", 22, PAPER, 1152)
		var dir := (center - camera).normalized()
		var edge := CENTER + dir * 92
		var side := dir.orthogonal() * 10
		draw_colored_polygon(PackedVector2Array([edge + dir * 18, edge + side, edge - side]), GOLD)
	_hud(camera)


func _hud(camera: Vector2) -> void:
	var me: Dictionary = _frame.fighters[_player]
	_box(24, 22, 280, 86, Color("102333ed"))
	_box(24, 22, 4, 86, GOLD)
	_text(44, 55, "存活  %02d / 60" % _alive, 20, PAPER)
	_text(204, 55, "%02d:%02d" % [int(_frame.tick / 1200.0), int(_frame.tick / 20.0) % 60], 19, GOLD)
	_text(44, 87, "真人 %d    机器人 %d" % [_frame.status.humans, _frame.status.bots], 16, MINT)
	var origin := Vector2(929, 23)
	var ratio := 199.0 / float(_frame.size)
	_box(925, 19, 207, 207, INK)
	_box(929, 23, 199, 199, Color("233c47"))
	var mid := origin + Vector2(99.5, 99.5)
	if _frame.radius > 0:
		draw_circle(mid, _frame.radius * ratio, Color("395954"))
		draw_circle(mid, _frame.radius * ratio, MINT, false, 1.5, true)
	for id in _frame.fighters:
		var unit: Dictionary = _frame.fighters[id]
		if unit.hp > 0 and id != _player:
			draw_circle(origin + unit.pos * ratio, 2 if unit.bot else 4, Color("f89379") if unit.bot else MINT)
	var marker := origin + camera * ratio
	draw_circle(marker, 7, INK)
	draw_circle(marker, 5, GOLD)
	_box(925, 226, 207, 62, INK)
	_text(925, 249, "安全区半径  %d m" % int(_frame.radius / 100.0), 15, PAPER, 207)
	for i in 3:
		draw_circle(Vector2(941 + i * 62, 272), 4, [GOLD, MINT, Color("f89379")][i])
		_text(952 + i * 62, 277, ["自己", "真人", "机器人"][i], 13, PAPER)
	_box(27, 498, 258, 58, Color("102333ed"))
	_text(44, 534, "HP  %d" % me.hp, 18, PAPER)
	_box(130, 520, 137, 12, INK)
	_box(130, 520, me.hp * 1.37, 12, MINT)
	_box(404, 508, 344, 40, Color("102333d9"))
	_text(404, 535, "W A S D   /   方向键移动", 18, PAPER, 344)
	if me.hp <= 0 or _frame.status.phase == 3:
		_box(365, 251, 422, 84, Color("102333ef"))
		var result := "你已淘汰" if me.hp <= 0 else "最后的幸存者"
		_text(365, 304, result, 28, GOLD, 422)
