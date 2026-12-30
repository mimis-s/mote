extends Control

const PLACES := ["雾松林地", "静水溪谷", "赤岩遗迹"]
const FOES := ["暮色角兽", "潮汐角兽", "熔岩角兽"]
const GOLD := Color("ffcb77")
const MINT := Color("78ebca")

@onready var gateway := $Gateway  # 当前连接及请求的唯一持有者。
@onready var arena := $Arena  # 本地战斗表现。
@onready var stages := [$Stage1, $Stage2, $Stage3]  # 关卡选择按钮。

var stage := 1  # 当前选中的关卡。
var last_battle := {}  # 仅保留本次会话中最近一次挑战的结果。
var busy := false  # 等待响应或播放战斗时禁止重复提交。
var training := false  # 单人挑战与实时大厅共用外围连接。
var playback := 0  # 切换会话时作废尚未结束的播放。
var messages: Array[String] = []  # 本次登录最近收到的通知，最新的在前。


func _ready() -> void:
	_skin($Back, false)
	$Back.pressed.connect(_training.bind(false))
	$Survival.training_requested.connect(_training.bind(true))
	$Survival.lock_changed.connect(_controls)
	for i in range(stages.size()):
		stages[i].pressed.connect(_select.bind(i + 1))
	$Action.pressed.connect(_action)
	$Replay.pressed.connect(_play.bind(true))
	$Login/Submit.pressed.connect(_login)
	$Login/Name.text_submitted.connect(func(_value): _login())
	$Logout.pressed.connect(_logout)
	$Inbox.pressed.connect(_toggle_inbox)
	_skin($Inbox, false)
	_skin($Login/Submit, true)
	_skin($Logout, false)
	for state in ["normal", "focus", "read_only"]:
		var style := StyleBoxFlat.new()
		style.bg_color = Color("142c3e")
		style.border_color = MINT if state == "focus" else Color("3b566b")
		style.set_border_width_all(2)
		style.set_corner_radius_all(6)
		style.content_margin_left = 14
		$Login/Name.add_theme_stylebox_override(state, style)
	gateway.logged_in.connect(_logged_in)
	gateway.reconnecting.connect(_reconnecting)
	gateway.logged_out.connect(_failed.bind("已登出"))
	gateway.battle_received.connect(_battle_received)
	gateway.notice_received.connect(_notice_received)
	gateway.failed.connect(_failed)
	_select(1)
	_training(false)
	$Login/Name.grab_focus()


func _training(enabled: bool) -> void:
	training = enabled
	for item in get_children():
		if item.is_in_group("training"):
			item.visible = enabled
	arena.set_process(enabled)
	$Survival.visible = not enabled
	$Title.visible = not enabled
	$Back.visible = enabled
	$Inbox.position = Vector2(44, 466) if enabled else Vector2(310, 559)
	$Messages.hide()
	$Backdrop.stage = stage if enabled else 1
	if enabled:
		_select(stage)


func _skin(button: Button, primary: bool, selected := false) -> void:
	var fill := GOLD if primary else Color("203850")
	var edge := GOLD if selected or primary else Color("3b566b")
	if selected:
		fill = Color("433a32")
	for state in ["normal", "hover", "pressed", "disabled", "focus"]:
		var style := StyleBoxFlat.new()
		style.bg_color = fill
		style.border_color = edge
		style.set_border_width_all(2)
		style.set_corner_radius_all(6)
		match state:
			"hover": style.bg_color = fill.lightened(.12)
			"pressed": style.bg_color = fill.darkened(.16)
			"disabled":
				style.bg_color = fill.darkened(.45)
				style.border_color = edge.darkened(.5)
			"focus":
				style.draw_center = false
				style.border_color = MINT
		button.add_theme_stylebox_override(state, style)
	var ink := Color("162333") if primary else (GOLD if selected else Color("ebefeb"))
	for state in ["font_color", "font_hover_color", "font_pressed_color", "font_focus_color"]:
		button.add_theme_color_override(state, ink)
	button.add_theme_color_override("font_disabled_color", Color("78919c") if not primary else Color("141c27"))


func _controls(locked: bool) -> void:
	busy = locked
	var fighting: bool = $Survival/Field.active
	$Title.text = $Survival.MODES[$Survival.mode - 1] if fighting else "雾 林 试 炼"
	$Inbox.visible = not messages.is_empty() and not fighting
	if fighting:
		$Messages.hide()
	$Action.disabled = locked or not gateway.online
	$Logout.disabled = $Action.disabled and not gateway.is_reconnecting()
	$Logout.text = "取消重连" if gateway.is_reconnecting() else "登出"
	$Replay.disabled = $Action.disabled or last_battle.is_empty()
	$Back.disabled = $Action.disabled
	for button in stages:
		button.disabled = $Action.disabled
	$Login/Submit.disabled = locked
	$Login/Name.editable = not locked


func _select(number: int) -> void:
	if busy:
		return
	stage = number
	$Backdrop.stage = stage
	arena.stage = stage
	arena.fallen = 0
	arena.hit = 0.0
	$Round.text = "第 %02d 关" % stage
	$StageName.text = PLACES[stage - 1]
	$Monster.text = FOES[stage - 1]
	$Notice.text = "准备就绪，发起挑战" if gateway.online else "选择关卡，登录后开始挑战"
	$Action.text = "发起挑战"
	for i in range(stages.size()):
		_skin(stages[i], false, i + 1 == stage)
	_skin($Action, true)
	_skin($Replay, false)
	_health(100, 40 + 20 * stage)
	_controls(false)


# 满血值仅用于首帧预览，战斗中的血量与结果全部来自服务器。
func _health(hp: int, enemy: int) -> void:
	var maximum := 40 + 20 * stage
	$HeroHP.text = "%d / 100" % hp
	$EnemyHP.text = "%d / %d" % [enemy, maximum]
	$HeroBar.size.x = 282 * clampf(hp / 100.0, 0, 1)
	$EnemyBar.size.x = 282 * clampf(float(enemy) / maximum, 0, 1)


func _login() -> void:
	if busy or gateway.online:
		return
	var account: String = $Login/Name.text.strip_edges()
	if not RegEx.create_from_string("^[a-zA-Z0-9_]{3,24}$").search(account):
		$Login/Hint.text = "账号须为 3–24 位英文字母、数字或下划线"
		return
	$Login/Hint.text = "正在登录…"
	_controls(true)
	gateway.login(account)


func _logout() -> void:
	if gateway.is_reconnecting():
		gateway.logout()
		return
	if busy or not gateway.online:
		return
	_controls(true)
	$Notice.text = "正在登出…"
	gateway.logout()


func _action() -> void:
	if busy or not gateway.online:
		return
	_controls(true)
	$Notice.text = "等待战斗结果…"
	gateway.challenge(stage)


func _logged_in(profile: Dictionary) -> void:
	$Login.hide()
	$Account.text = "%s    ID %s    攻击 %d" % [profile.account, profile.player_id, profile.attack]
	$Status.text = "●  在线"
	$Status.modulate = MINT
	_controls(false)
	_select(stage)
	_training(training)
	if not training:
		$Survival.restore(profile.player_id)


func _reconnecting(attempt: int, total: int) -> void:
	$Survival.suspend()
	playback += 1
	last_battle = {}
	_controls(true)
	$Status.text = "●  重连中"
	$Status.modulate = GOLD
	$Notice.text = "连接中断，正在自动重连（%d/%d）" % [attempt, total]
	$Action.text = "等待重连"


func _failed(reason: String) -> void:
	$Survival.reset()
	_training(false)
	messages.clear()
	$Messages.hide()
	$Messages/History.clear()
	$Inbox.hide()
	$Inbox.text = ""
	playback += 1
	last_battle = {}
	$Account.text = "尚未登录"
	$Status.text = "●  离线"
	$Status.modulate = Color.WHITE
	_controls(false)
	_select(1)
	$Login.show()
	$Login/Hint.text = reason
	$Login/Name.grab_focus()


func _notice_received(_event_id: String, text: String) -> void:
	messages.push_front(text)
	if messages.size() > 100:
		messages.pop_back()
	$Inbox.visible = not $Survival/Field.active
	_refresh_inbox()


func _toggle_inbox() -> void:
	$Messages.visible = not $Messages.visible
	_refresh_inbox()


func _refresh_inbox() -> void:
	if $Messages.visible:
		$Inbox.text = "  收起通知"
		$Messages/History.text = "\n\n".join(messages)
		$Messages/History.scroll_to_line(0)
	else:
		$Inbox.text = "  通知  ·  " + messages[0].replace("\n", " ").replace("\r", " ")


func _battle_received(battle: Dictionary) -> void:
	last_battle = battle
	_controls(false)
	_play()


func _play(replay := false) -> void:
	if busy or last_battle.is_empty():
		return
	_select(last_battle.stage)
	_controls(true)
	playback += 1
	var ticket := playback
	var hp := 100
	var prefix := "[本局回看]" if replay else "[战斗播放]"
	if OS.is_debug_build():
		print(prefix, " 开始 battle_id=", last_battle.battle_id, " stage=", stage)
	$Action.text = "战斗中"
	for i in range(last_battle.rounds.size()):
		var pair: Vector2i = last_battle.rounds[i]
		if OS.is_debug_build():
			print(prefix, " battle_id=", last_battle.battle_id, " round=", i + 1,
				" player_hp=", pair.x, " enemy_hp=", pair.y)
		$Round.text = "第 %02d 回合" % (i + 1)
		$Notice.text = "旅人出击"
		arena.strike(2)
		_health(hp, pair.y)
		await get_tree().create_timer(0.42).timeout
		if ticket != playback:
			return
		if pair.y > 0:
			$Notice.text = "%s反击" % FOES[stage - 1]
			arena.strike(1)
			hp = pair.x
			_health(hp, pair.y)
			await get_tree().create_timer(0.42).timeout
			if ticket != playback:
				return
	arena.fallen = 2 if last_battle.won else 1
	if OS.is_debug_build():
		print(prefix, " 结束 battle_id=", last_battle.battle_id, " won=", last_battle.won)
	$Notice.text = "%s   ·   %d 回合" % ["挑战成功" if last_battle.won else "挑战失败", last_battle.rounds.size()]
	$Action.text = "再次挑战"
	_controls(false)
