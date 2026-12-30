extends Node

signal logged_in(profile: Dictionary)
signal logged_out
signal battle_received(battle: Dictionary)
signal failed(reason: String)

const Codec := preload("res://net/game_codec.gd")
const TIMEOUT_MS := 8000

var url: String = ProjectSettings.get_setting("mote/gateway")
var online := false  # 收到角色资料后才开放挑战。
var _socket: WebSocketPeer  # 每次登录使用新连接和序号。
var _seq := 0  # 当前连接已经发出的最后一个序号。
var _deadline := 0  # 正在等待握手或响应时的截止时刻。
var _stage := 0  # 只在挑战关卡时使用。
var _login_packet := PackedByteArray()  # 握手完成后立即释放。
var _protocol := ""  # 当前等待响应的协议名。
var _sent_at := 0  # 最近一次请求发送的毫秒时刻，用于统计往返耗时。
var _player_id := ""  # 登录成功后用于关联当前连接的服务端日志。


func _log(message: String) -> void:
	if OS.is_debug_build():
		var player := " player_id=" + _player_id if not _player_id.is_empty() else ""
		print(Time.get_time_string_from_system(), " [网络]", player, " ", message)


func login(account: String) -> void:
	if _socket != null:
		return
	_login_packet = Codec.login(1, account)
	_log("开始连接网关")
	_socket = WebSocketPeer.new()
	_deadline = Time.get_ticks_msec() + TIMEOUT_MS
	if _socket.connect_to_url(url) != OK:
		_disconnect("无法连接网关，请检查地址")


func challenge(stage: int) -> void:
	if online and _deadline == 0:
		_stage = stage
		_send(Codec.challenge(_seq + 1, stage), "Challenge")


func logout() -> void:
	if online and _deadline == 0:
		_send(Codec.logout(_seq + 1), "Logout")


func _send(data: PackedByteArray, protocol: String) -> void:
	_protocol = protocol
	_seq += 1
	_sent_at = Time.get_ticks_msec()
	_deadline = _sent_at + TIMEOUT_MS
	if _socket.put_packet(data) != OK:
		_disconnect("发送失败，请重新登录")
		return
	_log("发送上行 seq=%d protocol=%s bytes=%d" % [_seq, protocol, data.size()])


func _process(_delta: float) -> void:
	if _socket == null:
		return
	_socket.poll()
	if _deadline > 0 and Time.get_ticks_msec() > _deadline:
		_disconnect("网关响应超时，请重新登录")
		return
	match _socket.get_ready_state():
		WebSocketPeer.STATE_OPEN:
			if _seq == 0:
				_log("网关连接成功")
				_send(_login_packet, "AccountLogin")
				_login_packet = PackedByteArray()
			elif _socket.get_available_packet_count() > 0:
				var data := _socket.get_packet()
				if _socket.was_string_packet() or data.size() > 65536:
					_disconnect("收到无效消息")
					return
				_receive(Codec.response(data), data.size())
		WebSocketPeer.STATE_CLOSED:
			if _socket.get_close_code() == 4001:
				_disconnect("账号已在其他设备登录")
				return
			_disconnect("连接已断开，请重新登录" if online else "无法连接，请先启动游戏服")


func _receive(msg: Dictionary, size_bytes: int) -> void:
	var stats := "ack=%s bytes=%d rtt_ms=%d" % [msg.get("ack", "?"), size_bytes, Time.get_ticks_msec() - _sent_at]
	if _deadline == 0 or msg.get("ack") != _seq:
		_log("拒绝下行 " + stats)
		_disconnect("协议版本或消息序号不匹配")
		return
	_deadline = 0
	if msg.has("error"):
		_log("收到下行 protocol=ErrorResponse %s code=%s" % [stats, msg.error])
		var errors := {"INVALID_ARGUMENT": "请求参数无效", "UNAVAILABLE": "服务暂不可用，请稍后重试"}
		_disconnect(errors.get(msg.error, "请求失败 · " + msg.error))
	elif _protocol == "Logout" and msg.has("logged_out"):
		_log("收到下行 protocol=LoggedOut " + stats)
		_disconnect("")
	elif _protocol == "AccountLogin" and msg.has("player_id"):
		_player_id = msg.player_id
		_log("收到下行 protocol=PlayerProfile %s attack=%d" % [stats, msg.attack])
		online = true
		logged_in.emit(msg)
	elif online and _protocol == "Challenge" and msg.get("stage") == _stage:
		_log("收到下行 protocol=BattleResult %s battle_id=%s stage=%d won=%s rounds=%d" % [
			stats, msg.battle_id, msg.stage, msg.won, msg.rounds.size()])
		battle_received.emit(msg)
	else:
		_disconnect("收到与请求不匹配的响应")


func _disconnect(reason: String) -> void:
	_log("连接结束 seq=%d reason=%s" % [_seq, reason])
	if _socket != null:
		_socket.close()
	_socket = null
	_login_packet = PackedByteArray()
	_seq = 0
	_player_id = ""
	_deadline = 0
	online = false
	if reason.is_empty():
		logged_out.emit()
	else:
		failed.emit(reason)


func _exit_tree() -> void:
	if _socket != null:
		_log("客户端退出，关闭连接")
		_socket.close()
