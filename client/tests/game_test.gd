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
	if Codec.request(1, 0).hex_encode() != "08011001a20100" or Codec.request(128, 3).hex_encode() != "0801108001aa01020803":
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
	scene.get_node("Action").pressed.emit()
	if not await _wait_idle() or not scene.gateway.online:
		return _fail(scene.get_node("Notice").text)
	print("游客登录通过")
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
	# 模拟连接中断，确保旧游客的资料和回看记录不会进入新会话。
	var previous: String = scene.get_node("Account").text
	scene.gateway._socket.close()
	var timeout := Time.get_ticks_msec() + 3000
	while scene.gateway.online and Time.get_ticks_msec() < timeout:
		await process_frame
	if scene.gateway.online or not scene.last_battle.is_empty():
		return _fail("断连后未清理游客状态")
	scene.get_node("Action").pressed.emit()
	if not await _wait_idle() or not scene.gateway.online or previous == scene.get_node("Account").text:
		return _fail("重新登录失败")
	print("断线清理和新游客登录通过")
	scene.queue_free()
	await process_frame
	quit(0)
