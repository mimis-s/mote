extends Node2D

# 384 × 172 的像素场景放大三倍，界面文字保持原始分辨率。
const HERO := [
	"...........gg......",
	".........gggg......",
	".......ggg.........",
	"......kwwwwwk......",
	".....kwsswwwwk.....",
	".....kswwwwwwk.....",
	".....kskkkkkkk.....",
	".....ksskaakak.....",
	"......kskkkkk.....w",
	"....krrrrrrrrk...ww",
	"..rrrkrgggrrk...ws.",
	"rrr..ksswwsk...ws..",
	"....rkswwwwk..ws...",
	"...rrksggggkggg....",
	"..rrrksbbbsksg.....",
	".rrrkbbkkbbkg.g....",
	"rrr.kbbk.kbbk......",
	"...ksssk.ksssk.....",
	"...kkkkk.kkkkk.....",
]
const BEAST := [
	"..g.............g..",
	"..gg...........gg..",
	"..kgg.........ggk..",
	"...kggkkkkkkkggk...",
	"...kkppplllpppkk...",
	"..kpppllllllppppk..",
	"..kpllllppppppppk..",
	".kpppppppppppppppk.",
	".kppkkkpppppkkkppk.",
	".kpdkyykkkkkyykdpk.",
	"kppdkyyykkkyyykdppk",
	"kppdkkkkkkkkkkkdppk",
	"kddpppppppppppppddk",
	"kddpppppgwgpppppddk",
	"kdddddpppgpppdddddk",
	".kkdddddddddddddkk.",
	"...kkkkkkkkkkkkk...",
]
const INK := {
	"k": Color("172439"), "s": Color("8796ae"), "w": Color("f4f2dc"),
	"b": Color("39536d"), "g": Color("edb65d"), "a": Color("60f7e9"),
	"r": Color("da504a"), "y": Color("ffe583"),
}
const FOES := [
	["704c99", "af80d4", "463269"],
	["41738f", "7bdace", "24405f"],
	["ae435c", "ff8c70", "612c53"],
]

var stage := 1  # 选择敌方配色和尺寸。
var time := 0.0  # 仅用于环境动画。
var hit := 0.0  # 单次受击闪光的剩余时间。
var victim := 0  # 受击方，1 为玩家，2 为敌人。
var fallen := 0  # 已经战败的一方。


func _process(delta: float) -> void:
	time += delta
	hit = maxf(0.0, hit - delta)
	queue_redraw()


func strike(target: int) -> void:
	victim = target
	hit = 0.28


func _box(x: int, y: int, w: int, h: int, color: Color) -> void:
	draw_rect(Rect2i(x, y, w, h), color)


func _fighter(side: int, x: int, sprite: Array, scale_px: int) -> void:
	var flashing := victim == side and hit > 0.16
	var shift := roundi(sin(hit / 0.28 * PI) * (8 if victim == side else 20))
	x += shift if victim == 2 else -shift
	_box(x - 21, 138, 42, 2, Color("172c39"))
	if fallen == side and hit <= 0:
		return
	var palette := INK.duplicate()
	palette["p"] = Color(FOES[stage - 1][0])
	palette["l"] = Color(FOES[stage - 1][1])
	palette["d"] = Color(FOES[stage - 1][2])
	var lift := roundi(sin(time * 3 + side))
	for y in range(sprite.size()):
		var row: String = sprite[y]
		for col in range(row.length()):
			var token := row[col]
			if token == ".":
				continue
			var dy := (sprite.size() - y) * scale_px
			_box(x + (col - 9) * scale_px, 139 - dy + lift, scale_px, scale_px, Color.WHITE if flashing else palette[token])
	if victim == side and hit > 0:
		for i in range(10):
			var ray := Vector2.from_angle(i * TAU / 10.0)
			var at := Vector2(x, 120) + ray * (40 - hit * 95)
			draw_line(at, at + ray * 7, Color("ffdb82"), 2)


func _draw() -> void:
	for i in range(32):
		var x := (i * 157) % 384
		var y := 67 + (i * 53) % 71
		_box(x + roundi(3 * sin(time + i)), y + roundi(4 * cos(time + i)), 1, 1, Color("ffda79"))
	_fighter(1, 108, HERO, 2)
	_fighter(2, 276, BEAST, 3 if stage == 3 else 2)
