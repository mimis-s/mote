extends SceneTree

# 启动两份完整主场景，分别登录并通过真实 WebSocket 和 KCP 访问游戏服。
const Main := preload("res://main.tscn")
const Survival := preload("res://survival.gd")
const Codec := preload("res://net/game_codec.gd")
const Peer := preload("res://net/battle_peer.gd")
var _url: String


func _initialize() -> void:
	_run.call_deferred()


func _check(ok: bool, reason: String) -> bool:
	if not ok:
		printerr("验证失败 ", reason)
		quit(1)
	return ok


func _wait(condition: Callable, reason: String, timeout := 6000) -> bool:
	var until := Time.get_ticks_msec() + timeout
	while not condition.call() and Time.get_ticks_msec() < until:
		await process_frame
	return _check(condition.call(), reason)


func _login(account: String) -> Control:
	var scene := Main.instantiate()
	root.add_child(scene)
	if not _url.is_empty():
		scene.gateway.url = _url
	scene.get_node("Login/Name").text = account
	scene.get_node("Login/Submit").pressed.emit()
	return scene


# 模拟 KCP 同包多段、乱序、丢包重传与重复到达。缺失中间段时不能越过空洞交付。
func _segment(sn: int, byte: int) -> PackedByteArray:
	var packet := PackedByteArray()
	packet.resize(Peer.HEADER + 1)
	packet.encode_u32(0, 718)
	packet[4] = Peer.PUSH
	packet.encode_u16(6, Peer.WINDOW)
	packet.encode_u32(12, sn)
	packet.encode_u32(20, 1)
	packet[Peer.HEADER] = byte
	return packet


func _check_order() -> bool:
	var sink := PacketPeerUDP.new()
	if sink.bind(0, "127.0.0.1") != OK:
		return false
	var peer := Peer.new()
	peer._udp = PacketPeerUDP.new()
	peer._udp.connect_to_host("127.0.0.1", sink.get_local_port())
	peer._conv = 718
	peer._input(_segment(2, 33) + _segment(0, 11))
	var ordered: bool = peer._stream == PackedByteArray([11])
	peer._input(_segment(0, 11) + _segment(1, 22) + _segment(2, 33))
	ordered = ordered and peer._stream == PackedByteArray([11, 22, 33]) and not peer.failed
	peer.close()
	sink.close()
	return ordered


func _run() -> void:
	var args := OS.get_cmdline_user_args()
	if not args.is_empty():
		_url = args[0]
	if not _check(Codec.movement(1, Vector2.LEFT).hex_encode() == "100118c701", "负方向编码"):
		return
	if not _check(_check_order(), "KCP 乱序重组"):
		return
	var suffix := Crypto.new().generate_random_bytes(6).hex_encode()
	var a := _login("red_" + suffix)
	var b := _login("sky_" + suffix)
	var left: Survival = a.get_node("Survival")
	var right: Survival = b.get_node("Survival")
	if not await _wait(func(): return not a.busy and not b.busy and a.gateway.online and b.gateway.online, "登录大厅"):
		return
	left.get_node("Start").pressed.emit()
	if not await _wait(func(): return left.state == Survival.State.QUEUED, "火力入队"):
		return
	left.get_node("Start").pressed.emit()
	if not await _wait(func(): return left.state == Survival.State.LOBBY, "取消匹配"):
		return
	print("进入大厅、火力入队和取消通过")
	for hub in [left, right]:
		hub.get_node("Blades").pressed.emit()
		hub.get_node("Start").pressed.emit()
	if not await _wait(func(): return left.state == Survival.State.QUEUED and right.state == Survival.State.QUEUED, "两人入队"):
		return
	var room := left.room
	if not _check(room == right.room and not room.is_empty(), "匹配房间不一致"):
		return
	if not await _wait(func(): return left.state == Survival.State.PLAYING and right.state == Survival.State.PLAYING, "KCP 首帧", 18000):
		return
	if not _check(left.snapshot.status.mode == 2 and left.snapshot.status.bots == 58 and right.snapshot.fighters.size() == 60 and left.snapshot.seed == right.snapshot.seed, "快照不一致"):
		return
	print("两名真人和 58 个机器人同局通过")
	var id := left.player
	var start: Vector2 = left.snapshot.fighters[id].pos
	Input.action_press("ui_left")
	var moved: bool = await _wait(func(): return left.snapshot.ack > 0 and right.snapshot.fighters[id].pos.x < start.x - 30, "另一个客户端未收到移动")
	Input.action_release("ui_left")
	if not moved:
		return
	print("移动、输入确认和跨客户端同步通过")
	var previous := left.peer
	previous.close()
	if not await _wait(func(): return left.peer != previous and left.state == Survival.State.PLAYING, "战斗连接恢复"):
		return
	a.gateway._socket.close(-1)
	if not await _wait(func(): return a.gateway.is_reconnecting(), "外围断线"):
		return
	if not await _wait(func(): return left.state == Survival.State.PLAYING and left.room == room and left.snapshot.fighters[id].pos.x < start.x, "重登恢复原局", 10000):
		return
	print("KCP 换票和网关重登恢复原局通过")
	left.get_node("Leave").pressed.emit()
	if not await _wait(func(): return left.state == Survival.State.LOBBY and right.snapshot.fighters[id].hp == 0, "弃权同步"):
		return
	right.get_node("Leave").pressed.emit()
	if not await _wait(func(): return right.state == Survival.State.LOBBY, "回到大厅"):
		return
	left.get_node("Retry").pressed.emit()
	if not await _wait(func(): return left.state == Survival.State.LOBBY and left.room.is_empty(), "退出后旧比赛仍可进入"):
		return
	print("弃权、清理比赛和返回大厅通过")
	a.queue_free()
	b.queue_free()
	await process_frame
	quit(0)
