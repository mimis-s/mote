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


func _stays_logged_out() -> bool:
	# 等过首次重试时间，检查没有遗留的连接或重试。
	await create_timer(1.2).timeout
	return scene.get_node("Login").visible and not scene.gateway.online \
		and not scene.gateway.is_reconnecting() and scene.gateway._socket == null


# 本机模拟一个只接收 TCP、不完成 WebSocket 握手的网关。只推进等待时钟，连接仍走真实网络。
func _check_retry_limit() -> bool:
	var unavailable := TCPServer.new()
	if unavailable.listen(0, "127.0.0.1") != OK:
		return false
	var gateway = scene.gateway
	var original: String = gateway.url
	gateway.url = "ws://127.0.0.1:%d/ws/v1" % unavailable.get_local_port()
	gateway._socket.close(-1)
	var attempts := 0
	var timeout := Time.get_ticks_msec() + 5000
	while not scene.get_node("Login").visible and Time.get_ticks_msec() < timeout:
		if gateway._retry_at > 0:
			gateway._retry_at = Time.get_ticks_msec()
		if unavailable.is_connection_available():
			var peer := unavailable.take_connection()
			attempts += 1
			peer.disconnect_from_host()
		await process_frame
	unavailable.stop()
	gateway.url = original
	return attempts == 5 and scene.get_node("Login/Hint").text.contains("重连失败") and await _stays_logged_out()


func _run() -> void:
	if Codec.login(1, "abc").hex_encode() != "08011001b201050a03616263" or Codec.challenge(128, 3).hex_encode() != "0801108001aa01020803":
		return _fail("请求编码错误")
	for hex in ["08011001a20107", "08011001aa0101ff", "08011001a2018080808080", "08021001a20100"]:
		if not Codec.response(hex.hex_decode()).is_empty():
			return _fail("错误信封未被拒绝")
	if Codec.response("08011001f201050a03424144".hex_decode()).get("error") != "BAD":
		return _fail("错误响应无法解析")
	var notice := Codec.response("0801c201080a02383112026869".hex_decode())
	if notice.get("event_id") != "81" or notice.get("text") != "hi" or Codec.notice_ack("81").hex_encode() != "08011000c201040a023831":
		return _fail("通知或回执协议错误")
	for invalid in ["08011001c201080a02383112026869", "0801c201070a013012026869", "0801c201040a023831"]:
		if not Codec.response(invalid.hex_decode()).is_empty():
			return _fail("未拒绝错误通知")
	scene = Main.instantiate()
	root.add_child(scene)
	var args := OS.get_cmdline_user_args()
	if not args.is_empty() and args[0] != "--idle":
		scene.gateway.url = args[0]
	if not scene.get_node("Login").visible:
		return _fail("启动未显示登录页")
	var user := "hero_" + Crypto.new().generate_random_bytes(8).hex_encode()
	scene.get_node("Login/Name").text = user
	scene.get_node("Login/Submit").pressed.emit()
	if not await _wait_idle() or not scene.gateway.online:
		return _fail(scene.get_node("Login/Hint").text)
	print("首次登录自动创建角色通过")
	if not scene.get_node("Survival").visible or scene.gateway._seq != 2:
		return _fail("登录后未进入大厅或未查询当前比赛")
	scene.get_node("Survival/Solo").pressed.emit()
	if args.has("--idle"):
		# 跨过网关的 120 秒读超时，检查原连接未被自动重连悄悄替换。
		var original: WebSocketPeer = scene.gateway._socket
		await create_timer(130.0).timeout
		if not scene.gateway.online or scene.gateway._socket != original or scene.gateway._seq != 2:
			return _fail("空闲期间连接被替换或心跳占用了业务序号")
		print("空闲 130 秒后仍持有原连接，业务序号未变化")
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
	# 直接断开底层连接，不模拟点击登录。
	var previous: String = scene.get_node("Account").text
	scene.gateway._socket.close(-1)
	var timeout := Time.get_ticks_msec() + 3000
	while scene.gateway.online and Time.get_ticks_msec() < timeout:
		await process_frame
	if not scene.gateway.is_reconnecting() or not scene.last_battle.is_empty() or scene.get_node("Login").visible:
		return _fail("断连后未进入自动重连状态")
	if not scene.get_node("Action").disabled or scene.get_node("Logout").disabled:
		return _fail("重连期间应禁止挑战并允许取消")
	if not await _wait_idle() or not scene.gateway.online or previous != scene.get_node("Account").text:
		return _fail("自动重连未恢复同一角色")
	if scene.gateway._seq != 1 or scene.stage != 3:
		return _fail("重连后未重置连接序号或丢失已选关卡")
	scene.get_node("Action").pressed.emit()
	if not await _wait_idle() or scene.last_battle.get("stage") != 3:
		return _fail("重连后挑战失败")
	print("断线自动重连、角色校验和恢复挑战通过")
	# 请求已经发出时中断，重连后不能重复发起战斗。
	scene.get_node("Action").pressed.emit()
	scene.gateway._socket.close(-1)
	if not await _wait_idle() or not scene.gateway.online or scene.gateway._seq != 1 or not scene.last_battle.is_empty():
		return _fail("重连后重复执行了挑战")
	scene.get_node("Logout").pressed.emit()
	if not await _wait_idle() or not await _stays_logged_out():
		return _fail("登出失败")
	scene.get_node("Login/Submit").pressed.emit()
	if not await _wait_idle() or not scene.gateway.online:
		return _fail("再次登录失败")
	scene.get_node("Logout").pressed.emit()
	scene.gateway._socket.close(-1)
	if not await _wait_idle() or not await _stays_logged_out():
		return _fail("登出丢失回包时发生重连")
	print("主动登出和登出时断线均不重连")
	scene.get_node("Login/Submit").pressed.emit()
	if not await _wait_idle() or not scene.gateway.online:
		return _fail("取消重连前登录失败")
	scene.gateway._socket.close(-1)
	await process_frame
	await process_frame
	if not scene.gateway.is_reconnecting():
		return _fail("未进入重连等待")
	scene.get_node("Logout").pressed.emit()
	if not await _stays_logged_out():
		return _fail("取消重连失败")
	print("取消重连通过")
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
	if scene.get_node("Login/Hint").text != "账号已在其他设备登录" or not await _stays_logged_out() or not other.gateway.online:
		return _fail("顶号未返回登录页 " + scene.get_node("Login/Hint").text)
	print("创号、登出、异地登录与顶号通过")
	# 当前 other 在线，先让它断网，再由主场景登录。旧连接无法收到 4001。
	other.gateway._socket.close(-1)
	await process_frame
	await process_frame
	if not other.gateway.is_reconnecting():
		return _fail("旧设备没有进入重连等待")
	scene.get_node("Login/Submit").pressed.emit()
	if not await _wait_idle() or not scene.gateway.online:
		return _fail("断网期间新设备登录失败")
	timeout = Time.get_ticks_msec() + 5000
	while other.gateway.is_reconnecting() and Time.get_ticks_msec() < timeout:
		await process_frame
	if other.gateway.online or other.gateway.is_reconnecting() or not other.get_node("Login").visible \
			or other.get_node("Login/Hint").text != "账号已在其他设备登录":
		return _fail("旧设备未停止重连")
	scene.get_node("Survival/Solo").pressed.emit()
	scene.get_node("Action").pressed.emit()
	if not await _wait_idle() or not scene.gateway.online or scene.last_battle.get("stage") != 1:
		return _fail("旧设备抢回了新设备的会话")
	print("离线期间被顶号，旧设备重连被拒绝，新设备仍可挑战")
	other.queue_free()
	if not await _check_retry_limit():
		return _fail("网关持续不可用时未在重试上限停止")
	print("连续 5 次重连失败后停止并返回登录页")
	scene.queue_free()
	await process_frame
	quit(0)
