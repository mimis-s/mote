extends SceneTree

# 先验证固定协议向量，再通过主场景按钮访问真实网关。
const Codec := preload("res://net/game_codec.gd")
const Main := preload("res://main.tscn")

var scene: Control  # 被测的游戏场景。


func _initialize() -> void:
	_run.call_deferred()


func _fail(reason: String) -> void:
	printerr(reason)
	quit(1)


func _wait_idle() -> bool:
	var timeout := Time.get_ticks_msec() + 10000
	while scene.busy and Time.get_ticks_msec() < timeout:
		await process_frame
	return not scene.busy


func _run() -> void:
	if Codec.login(1, "abc").hex_encode() != "08011001b201050a03616263" or Codec.challenge(128, 3).hex_encode() != "0801108001aa01020803":
		return _fail("请求编码错误")
	for hex in ["08011001a20107", "08011001aa0101ff", "08011001a2018080808080", "08021001a20100"]:
		if not Codec.response(hex.hex_decode()).is_empty():
			return _fail("错误信封未被拒绝")
	if Codec.response("08011001f201050a03424144".hex_decode()).get("error") != "BAD":
		return _fail("错误响应无法解析")
	scene = Main.instantiate()
	root.add_child(scene)
	var args := OS.get_cmdline_user_args()
	if not args.is_empty():
		scene.gateway.url = args[0]
	if not scene.get_node("Login").visible:
		return _fail("启动未显示登录页")
	var user := "hero_" + Crypto.new().generate_random_bytes(8).hex_encode()
	scene.get_node("Login/Name").text = user
	scene.get_node("Login/Submit").pressed.emit()
	if not await _wait_idle() or not scene.gateway.online:
		return _fail(scene.get_node("Login/Hint").text)
	print("首次登录自动创建角色通过")
	for stage in [1, 2, 3]:
		scene.get_node("Stage%d" % stage).pressed.emit()
		scene.get_node("Action").pressed.emit()
		if not await _wait_idle() or scene.last_battle.get("stage") != stage:
			return _fail("挑战失败 " + scene.get_node("Notice").text)
		var battle: Dictionary = scene.last_battle
		var expected: Vector2i = [Vector2i(70, 0), Vector2i(40, 0), Vector2i(0, 20)][stage - 1]
		if battle.won != (stage < 3) or battle.rounds.back() != expected:
			return _fail("关卡结算错误")
		print("关卡 ", stage, " 通过 ", expected)
	var battle_id: String = scene.last_battle.battle_id
	scene.get_node("Replay").pressed.emit()
	if not scene.busy or not await _wait_idle() or scene.last_battle.battle_id != battle_id:
		return _fail("本局回看失败")
	print("本局回看通过")
	# 模拟连接中断，确保重登恢复同一角色，清除旧会话的回看记录。
	var previous: String = scene.get_node("Account").text
	scene.gateway._socket.close()
	var timeout := Time.get_ticks_msec() + 3000
	while scene.gateway.online and Time.get_ticks_msec() < timeout:
		await process_frame
	if scene.gateway.online or not scene.last_battle.is_empty():
		return _fail("断连后未清理会话状态")
	scene.get_node("Login/Name").text_submitted.emit(user)
	if not await _wait_idle() or not scene.gateway.online or previous != scene.get_node("Account").text:
		return _fail("重新登录失败")
	print("断线清理和重新登录通过")
	scene.get_node("Logout").pressed.emit()
	if not await _wait_idle() or scene.gateway.online or not scene.get_node("Login").visible:
		return _fail("登出失败")
	scene.get_node("Login/Submit").pressed.emit()
	if not await _wait_idle() or not scene.gateway.online or previous != scene.get_node("Account").text:
		return _fail("登出后角色未恢复")
	var other := Main.instantiate()
	root.add_child(other)
	other.gateway.url = scene.gateway.url
	other.get_node("Login/Name").text = user
	other.get_node("Login/Submit").pressed.emit()
	timeout = Time.get_ticks_msec() + 10000
	while (other.busy or scene.gateway.online) and Time.get_ticks_msec() < timeout:
		await process_frame
	if not other.gateway.online or other.get_node("Account").text != previous:
		return _fail("异地登录未恢复同一角色")
	if scene.gateway.online or scene.get_node("Login/Hint").text != "账号已在其他设备登录":
		return _fail("顶号未返回登录页 " + scene.get_node("Login/Hint").text)
	other.queue_free()
	print("创号、登出、异地登录与顶号通过")
	scene.queue_free()
	await process_frame
	quit(0)
