extends Control

signal training_requested
signal lock_changed(locked: bool)

const Codec := preload("res://net/game_codec.gd")
const BattlePeer := preload("res://net/battle_peer.gd")
const GOLD := Color("ffcb77")
const MINT := Color("78ebca")
const PAPER := Color("f4f2dc")
const MODES := ["火力生存", "刀剑生存"]
enum State { LOBBY, JOINING, QUEUED, CANCELING, QUERYING, CONNECTING, PLAYING, LEAVING, RESULT, OFFLINE }

@onready var gateway := $"../Gateway"  # 所有外围消息都走原来的登录连接。
@onready var font: Font = $"../Brand".get_theme_font("font")
@onready var field := $Field
var state := State.LOBBY
var mode := 1
var room := ""  # 仅用于取消、弃权和核对推送，不作为查询身份。
var player := ""
var snapshot := {}  # 最后一个校验通过的服务器快照。
var peer: BattlePeer
var _until := 0  # 排队预计完成时刻。
var _attempt := 0  # 战斗通道独立重连次数。
var _ready_id := ""  # 回执和推送交错时，在当前请求结束后查询。
var _message := ""
var _modes: Array[Button] = []
var _start: Button
var _solo: Button
var _leave: Button
var _retry: Button
var _clock := 0


func _ready() -> void:
	gateway.match_ready.connect(_on_ready_id)
	gateway.match_status.connect(_status)
	gateway.match_info.connect(_info)
	gateway.match_error.connect(_error)
	var details := Control.new()
	details.name = "Details"
	details.size = size
	details.mouse_filter = Control.MOUSE_FILTER_IGNORE
	details.draw.connect(_draw_options)
	for i in 2:
		var button := _button("Firearms" if i == 0 else "Blades", "", Rect2(733, 122 + i * 104, 374, 90))
		button.tooltip_text = MODES[i]
		button.pressed.connect(_select.bind(i + 1))
		_modes.append(button)
	_start = _button("Start", "开始匹配", Rect2(733, 406, 374, 68))
	_start.pressed.connect(_start_or_cancel)
	_solo = _button("Solo", "单人试炼   ›", Rect2(44, 486, 208, 58))
	_solo.pressed.connect(func(): training_requested.emit())
	_leave = _button("Leave", "退出对局", Rect2(974, 503, 146, 48))
	_leave.pressed.connect(_exit_battle)
	_retry = _button("Retry", "查询对局", Rect2(733, 489, 374, 46))
	_retry.pressed.connect(_query)
	add_child(details)
	_set_state(State.LOBBY)


func _button(key: String, title: String, box: Rect2) -> Button:
	var button := Button.new()
	button.name = key
	button.text = title
	button.position = box.position
	button.size = box.size
	button.add_theme_font_override("font", font)
	button.add_theme_font_size_override("font_size", 23 if key == "Start" else 18)
	button.mouse_default_cursor_shape = Control.CURSOR_POINTING_HAND
	add_child(button)
	get_parent()._skin(button, key == "Start")
	return button


func _select(number: int) -> void:
	mode = number
	for i in 2:
		get_parent()._skin(_modes[i], false, mode == i + 1)
	field.mode = mode
	$Details.queue_redraw()


func _set_state(next: State, message := "") -> void:
	state = next
	_message = message
	var in_field := state in [State.PLAYING, State.LEAVING, State.RESULT]
	var lobby := state == State.LOBBY
	_start.visible = not in_field
	_start.disabled = not lobby and state != State.QUEUED
	_start.text = "开始匹配" if lobby else "取消匹配" if state == State.QUEUED else "请稍候…"
	_solo.visible = not in_field
	_solo.disabled = not lobby
	_retry.visible = lobby
	_leave.visible = in_field
	_leave.disabled = state == State.LEAVING
	_leave.text = "返回大厅" if state == State.RESULT else "退出对局"
	for button in _modes:
		button.disabled = not lobby
		button.visible = not in_field
	field.active = in_field
	_select(mode)
	lock_changed.emit(not lobby)
	queue_redraw()


func restore(id: String) -> void:
	player = id
	_attempt = 0
	_query()


func suspend() -> void:
	_close()
	_set_state(State.OFFLINE, "网关连接中断，正在重连…")


func reset() -> void:
	_close()
	room = ""
	_ready_id = ""
	_until = 0
	_attempt = 0
	snapshot = {}
	field.clear()
	_set_state(State.LOBBY)


func _close() -> void:
	if peer != null:
		peer.close()
		peer = null


func _exit_tree() -> void:
	_close()


func _start_or_cancel() -> void:
	if state == State.LOBBY:
		_set_state(State.JOINING, "正在加入队列…")
		gateway.request_match(Codec.Action.JOIN, mode)
	elif state == State.QUEUED:
		_set_state(State.CANCELING, "正在取消匹配…")
		gateway.request_match(Codec.Action.CANCEL, 0, room)


func _on_ready_id(id: String) -> void:
	if not visible or state in [State.PLAYING, State.CONNECTING, State.LEAVING, State.RESULT]:
		return
	if not room.is_empty() and room != id:
		return
	if state in [State.JOINING, State.CANCELING, State.QUERYING]:
		_ready_id = id
	else:
		_query()


func _query() -> void:
	_ready_id = ""
	_set_state(State.QUERYING, "正在查询当前对局…" if _attempt == 0 else "正在恢复战斗连接…")
	gateway.get_match()


func _status(status: Dictionary) -> void:
	if status.phase == Codec.Phase.IDLE:
		reset()
		return
	room = status.id
	mode = status.mode
	if status.phase == Codec.Phase.PLAYING or _ready_id == room:
		_query()
		return
	_until = Time.get_ticks_msec() + status.remaining_ms
	_set_state(State.QUEUED)


func _info(info: Dictionary) -> void:
	if info.phase == Codec.Phase.IDLE:
		if not _ready_id.is_empty():
			_query()
		elif _until > 0 and Time.get_ticks_msec() < _until + 3000:
			_set_state(State.QUEUED)
		else:
			reset()
		return
	_until = 0
	room = info.id
	mode = info.mode
	_close()
	peer = BattlePeer.new()
	_set_state(State.CONNECTING, "正在连接战斗服…")
	if not peer.open(info.endpoint, info.ticket):
		_lost()


func _error(code: String) -> void:
	if state == State.CANCELING or (state == State.LEAVING and code == "INVALID_ARGUMENT"):
		_until = 0
		_query()
		return
	reset()
	_set_state(State.LOBBY, "匹配服务暂不可用，请稍后重试" if code == "UNAVAILABLE" else "操作未成功，请重新查询")


func _lost() -> void:
	_close()
	if _attempt < 2:
		_attempt += 1
		_query()
	else:
		reset()
		_set_state(State.LOBBY, "战斗连接超时，请重新查询对局")


func _exit_battle() -> void:
	if state == State.RESULT:
		reset()
	elif state == State.PLAYING:
		_set_state(State.LEAVING)
		_close()
		gateway.request_match(Codec.Action.LEAVE, 0, room)


func _process(_delta: float) -> void:
	if not visible or not gateway.online:
		return
	if state == State.QUEUED:
		var now := Time.get_ticks_msec()
		if now > _until + 3000:
			# 推送丢失时仅在预计开局后补查一次。
			_query()
		elif now >= _clock:
			_clock = now + 100
			$Details.queue_redraw()
	if peer == null:
		return
	var axis := Vector2(
		int(Input.is_key_pressed(KEY_D) or Input.is_action_pressed("ui_right")) - int(Input.is_key_pressed(KEY_A) or Input.is_action_pressed("ui_left")),
		int(Input.is_key_pressed(KEY_S) or Input.is_action_pressed("ui_down")) - int(Input.is_key_pressed(KEY_W) or Input.is_action_pressed("ui_up")))
	if not get_window().has_focus() and DisplayServer.get_name() != "headless":
		axis = Vector2.ZERO
	var frame := peer.poll(axis)
	if peer.failed:
		_lost()
		return
	if frame.is_empty():
		return
	if frame.status.id != room or not frame.fighters.has(player):
		_lost()
		return
	snapshot = frame
	field.update_frame(frame, player)
	if state == State.CONNECTING:
		_attempt = 0
		_set_state(State.PLAYING)
		_leave.release_focus()
		if OS.is_debug_build():
			print("[战斗] KCP 已入场 match_id=", room, " player_id=", player, " tick=", frame.tick)
	if frame.status.phase == Codec.Phase.FINISHED:
		_close()
		_set_state(State.RESULT)


# 按钮文字和像素图标绘制在独立的透明前景，不拦截鼠标与键盘事件。
func _text(pos: Vector2, text: String, px: int, ink: Color, width := -1) -> void:
	$Details.draw_string(font, pos, text, HORIZONTAL_ALIGNMENT_LEFT if width < 0 else HORIZONTAL_ALIGNMENT_CENTER, width, px, ink)


func _icon(at: Vector2, blade: bool, color: Color) -> void:
	var shape := [
		"................ww.", "...............ww..", "..............ww...", ".............ww....",
		"............ww.....", "...........ww......", "..........ww.......", ".........ww........",
		"......g.www........", ".......gww.........", ".......gg..........", "......s..g.........",
		".....s....g........", "....s..............", "...g..............."
	] if blade else [
		"...................", "...................", ".........ggg.......", "..........g........",
		"......wwwwwwwwww...", "..ggggwwwwwwwwwwggg", "..gg..wwwwwww......", "..g....w..gg.......",
		"......ww...gg......", "......g............", "..................."
	]
	for y in shape.size():
		var row: String = shape[y]
		for x in row.length():
			if row[x] != ".":
				var ink := color if row[x] == "g" else PAPER if row[x] == "w" else Color("83acbf")
				$Details.draw_rect(Rect2(at + Vector2(x * 3, y * 3), Vector2(3, 3)), ink)


func _draw_options() -> void:
	if field.active:
		return
	_text(Vector2(734, 62), "生存大厅", 34, PAPER)
	_text(Vector2(1000, 59), "单排  /  60 人", 16, MINT)
	_text(Vector2(735, 96), "选择作战模式", 17, Color("9ab5c5"))
	for i in 2:
		var y := 122 + i * 104
		var chosen := mode == i + 1
		var color := GOLD if chosen else MINT
		_icon(Vector2(747, y + (20 if i else 29)), i == 1, color)
		_text(Vector2(831, y + 40), MODES[i], 22, GOLD if chosen else PAPER)
		_text(Vector2(832, y + 67), "F I R E A R M S" if i == 0 else "B L A D E S", 12, Color("a6bfcb"))
		var dot := Vector2(1076, y + 45)
		$Details.draw_circle(dot, 9, color if chosen else Color("718998"), false, 2, true)
		if chosen:
			$Details.draw_circle(dot, 5, GOLD)
	if state == State.QUEUED:
		var left := maxi(0, _until - Time.get_ticks_msec())
		_text(Vector2(735, 358), "正在匹配   ·   %s" % MODES[mode - 1], 18, MINT)
		_text(Vector2(1024, 358), "%.1f 秒" % (left / 1000.0), 17, PAPER)
		$Details.draw_rect(Rect2(735, 378, 370, 5), Color("33495b"))
		$Details.draw_rect(Rect2(735, 378, 370 * clampf(1.0 - left / 10000.0, 0, 1), 5), MINT)
	else:
		_text(Vector2(733, 370), _message if _message else "优先匹配真人，空位由机器人补齐", 17, GOLD if _message else Color("aac3ce"), 374)
