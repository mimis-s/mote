extends Node2D

# 地形只在关卡变化时重绘，动态角色和浮光由上层单独绘制。
const COLORS := [
	["27485d", "ffd49a", "799794", "43767c", "24545e", "143b49"],
	["1c3058", "92deed", "688daa", "355a83", "233e65", "172d4a"],
	["41253f", "ff955b", "9a5460", "773d52", "522f49", "321f36"],
]
var stage := 1:  # 当前关卡的天空、山脊和树木色板。
	set(value):
		if stage != value:
			stage = value
			queue_redraw()
var _rng := RandomNumberGenerator.new()  # 决定山林分布。


func _box(x: int, y: int, w: int, h: int, color: Color) -> void:
	draw_rect(Rect2i(x, y, w, h), color)


func _pine(x: int, y: int, height: int, color: Color) -> void:
	_box(x - 1, y - height, 3, height, color)
	for i in range(5):
		var extent := roundi(height * (0.07 + i * 0.028))
		var top := y - height + i * height * 0.135
		for n in range(5):
			var half := roundi(extent * (n + 1) / 5.0)
			_box(x - half, roundi(top + n * height * 0.05), 2 * half + 1, ceili(height * 0.055), color)


func _draw() -> void:
	_rng.seed = 290 + stage
	var colors: Array = COLORS[stage - 1]
	for row in range(36):
		_box(0, row * 4, 384, 4, Color(colors[0]).lerp(Color(colors[1]), row / 35.0))
	for radius in [46, 35, 26]:
		draw_circle(Vector2(192, 84), radius, Color("fff2a427"))
	draw_circle(Vector2(192, 84), 21, Color("ffedb9"))
	for i in range(23):
		_box(_rng.randi_range(0, 369), _rng.randi_range(34, 99), _rng.randi_range(14, 59), _rng.randi_range(1, 3), Color("ffeac332"))
	# 山脊、远处的松林和两侧的遗迹。
	for layer in range(3):
		var shade := Color(colors[layer + 2])
		for x in range(0, 384, 3):
			var y := roundi(95 + layer * 14 - absf(x - 192) * 0.18 + sin(x * .049 + layer * 4) * 8 + cos(x * .104) * 3)
			_box(x, y, 3, 150 - y, shade)
			if layer > 0 and x % 9 == 0:
				_pine(x, y + 7, _rng.randi_range(9, 26), shade)
	for side in [0, 1]:
		for i in range(7):
			var px := _rng.randi_range(0, 85)
			_pine(px if side == 0 else 384 - px, 144, 118 - px + _rng.randi_range(-15, 15), Color(colors[5]))
		var x: int = 27 if side == 0 else 337
		_box(x, 73, 20, 68, Color("213847"))
		_box(x + 4, 76, 3, 61, Color("405365"))
		for y in [72, 76, 125, 134]:
			_box(x - 4, y, 28, 4, Color("162f40"))
			_box(x - 4, y, 28, 1, Color("687777"))
		_box(x + 7, 78, 11, 30, Color("9e4443"))
		_box(x + 8, 78, 1, 30, Color("ee9462"))
		draw_colored_polygon(PackedVector2Array([Vector2(x+13,87), Vector2(x+16,92), Vector2(x+13,97), Vector2(x+10,92)]), Color("ffca76"))
	_box(0, 140, 384, 32, Color("132737"))
	for i in range(3):
		for x in range(-24 + 12 * (i % 2), 384, 24):
			_box(x, 142 + i * 7, 23, 6, Color("273e4a").darkened(i * .16 + _rng.randf() * .12))
	_box(0, 139, 384, 2, Color("b3b178"))
	_box(0, 141, 384, 2, Color("658662"))
	for i in range(140):
		var x := _rng.randi_range(0, 383)
		_box(x, 139 - _rng.randi_range(1, 4), 1, 4, Color("799260"))
	for row in range(54):
		_box(0, 22 + row, 384, 1, Color(0.03, 0.08, 0.14, 0.6 * (1.0 - row / 54.0)))
