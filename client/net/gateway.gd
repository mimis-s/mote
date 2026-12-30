extends Node

signal logged_in(profile: Dictionary)
signal logged_out
signal reconnecting(attempt: int, total: int)
signal battle_received(battle: Dictionary)
signal notice_received(event_id: String, text: String)
signal match_ready(room: String)
signal match_status(status: Dictionary)
signal match_info(info: Dictionary)
signal match_error(code: String)
signal failed(reason: String)

const Codec := preload("res://net/game_codec.gd")
const TIMEOUT_MS := 8000
const HEARTBEAT_SECONDS := 30  # WebSocket 控制帧独立于业务请求和序号。
const RETRY_SECONDS := [1, 2, 4, 8, 8]
const SESSION_REPLACED := 4001

var url: String = ProjectSettings.get_setting("mote/gateway")
var online := false  # 收到角色资料后才开放挑战。
var _socket: WebSocketPeer  # 每次登录使用新连接和序号。
var _seq := 0  # 当前连接已经发出的最后一个序号。
var _deadline := 0  # 正在等待握手或响应时的截止时刻。
var _stage := 0  # 只在挑战关卡时使用。
var _account := ""  # 只在当前会话内保留账号，重连使用服务端返回的规范名称。
var _epoch := ""  # 只在内存保留本次主动登录的代次，禁止写入调试日志。
var _attempt := 0  # 包含等待和连接中的本轮重试次数，登录成功后清零。
var _retry_at := 0  # 下次连接的单调时钟时间，零表示没有等待中的重试。
var _protocol := ""  # 当前等待响应的协议名。
var _sent_at := 0  # 最近一次请求发送的毫秒时刻，用于统计往返耗时。
var _player_id := ""  # 登录成功后用于关联当前连接的服务端日志。
var _seen_notices: Array[String] = []  # 自动重连保留近期编号，回执丢失时只补回执。


func _log(message: String) -> void:
	if OS.is_debug_build():
		var player := " player_id=" + _player_id if not _player_id.is_empty() else ""
		print(Time.get_time_string_from_system(), " [网络]", player, " ", message)


func login(account: String) -> void:
	if _socket != null or is_reconnecting():
		return
	_account = account
	_connect_gateway()


func is_reconnecting() -> bool:
	return _attempt > 0


func _connect_gateway() -> void:
	_retry_at = 0
	_log("开始连接网关")
	_socket = WebSocketPeer.new()
	_socket.heartbeat_interval = HEARTBEAT_SECONDS
	_deadline = Time.get_ticks_msec() + TIMEOUT_MS
	if _socket.connect_to_url(url) != OK:
		_network_failure("无法连接网关，请检查地址")


func challenge(stage: int) -> void:
	if online and _deadline == 0:
		_stage = stage
		_send(Codec.challenge(_seq + 1, stage), "ReqChallenge")


func request_match(action: int, mode := 0, room := "") -> void:
	if online and _deadline == 0:
		_send(Codec.match_request(_seq + 1, action, mode, room), "ReqMatch")


func get_match() -> void:
	if online and _deadline == 0:
		_send(Codec.get_match(_seq + 1), "ReqGetMatch")


func logout() -> void:
	if is_reconnecting():
		_disconnect("")
	elif online and _deadline == 0:
		_send(Codec.logout(_seq + 1), "ReqLogout")


func _send(data: PackedByteArray, protocol: String) -> void:
	_protocol = protocol
	_seq += 1
	_sent_at = Time.get_ticks_msec()
	_deadline = _sent_at + TIMEOUT_MS
	if _socket.put_packet(data) != OK:
		_network_failure("发送失败")
		return
	_log("发送上行 seq=%d protocol=%s bytes=%d" % [_seq, protocol, data.size()])


func _process(_delta: float) -> void:
	if _socket == null:
		if _retry_at > 0 and Time.get_ticks_msec() >= _retry_at:
			_connect_gateway()
		return
	_socket.poll()
	match _socket.get_ready_state():
		WebSocketPeer.STATE_CLOSED:
			# 先判定顶号，再处理超时，避免同一帧内误发起重登。
			_network_failure("连接已断开" if online else "无法连接，请先启动游戏服")
			return
		WebSocketPeer.STATE_OPEN:
			if _seq == 0:
				_log("网关连接成功")
				if is_reconnecting() and _epoch.is_empty():
					_disconnect("登录已失效，请重新登录")
					return
				_send(Codec.login(1, _account, _epoch), "ReqLogin")
			elif _socket.get_available_packet_count() > 0:
				var data := _socket.get_packet()
				if _socket.was_string_packet() or data.size() > 65536:
					_disconnect("收到无效消息")
					return
				_receive(Codec.response(data), data.size())
	if _deadline > 0 and Time.get_ticks_msec() >= _deadline:
		_network_failure("网关响应超时")


func _receive(msg: Dictionary, size_bytes: int) -> void:
	if msg.has("ready_id") and online:
		if _protocol != "ReqLogout":
			_log("收到下行 protocol=RespMatchReady match_id=%s bytes=%d" % [msg.ready_id, size_bytes])
			match_ready.emit(msg.ready_id)
		return
	if msg.has("event_id") and online:
		if _protocol == "ReqLogout":
			return  # 登出已在途，留到下次登录补发。
		var event_id: String = msg.event_id
		_log("收到下行 protocol=RespNotice event_id=%s bytes=%d" % [event_id, size_bytes])
		if not _seen_notices.has(event_id):
			_seen_notices.append(event_id)
			if _seen_notices.size() > 100:
				_seen_notices.pop_front()
			notice_received.emit(event_id, msg.text)
		# 回执独立于正在等待的挑战，不能更新序号、请求名或超时。
		var ack := Codec.notice_ack(event_id)
		if _socket.put_packet(ack) != OK:
			_network_failure("通知回执发送失败")
			return
		_log("发送上行 protocol=ReqNoticeAck event_id=%s bytes=%d" % [event_id, ack.size()])
		return
	var stats := "ack=%s bytes=%d rtt_ms=%d" % [msg.get("ack", "?"), size_bytes, Time.get_ticks_msec() - _sent_at]
	if _deadline == 0 or msg.get("ack") != _seq:
		_log("拒绝下行 " + stats)
		_disconnect("协议版本或消息序号不匹配")
		return
	_deadline = 0
	if msg.has("error"):
		_log("收到下行 protocol=RespError %s code=%s" % [stats, msg.error])
		if _protocol in ["ReqMatch", "ReqGetMatch"] and msg.error in ["INVALID_ARGUMENT", "UNAVAILABLE"]:
			match_error.emit(msg.error)
			return
		if is_reconnecting() and msg.error == "UNAVAILABLE":
			_network_failure("服务暂不可用")
			return
		var errors := {
			"INVALID_ARGUMENT": "请求参数无效", "UNAVAILABLE": "服务暂不可用，请稍后重试",
			"SESSION_REPLACED": "账号已在其他设备登录", "SESSION_EXPIRED": "登录已失效，请重新登录",
		}
		_disconnect(errors.get(msg.error, "请求失败 · " + msg.error))
	elif _protocol == "ReqLogout" and msg.has("logged_out"):
		_log("收到下行 protocol=RespLogout " + stats)
		_disconnect("")
	elif _protocol == "ReqLogin" and msg.has("player_id"):
		if is_reconnecting() and (msg.player_id != _player_id or msg.account != _account or msg.session_epoch != _epoch):
			_disconnect("重连角色不一致，请重新登录")
			return
		_account = msg.account
		_player_id = msg.player_id
		_epoch = msg.session_epoch
		msg.erase("session_epoch")
		_attempt = 0
		_log("收到下行 protocol=RespLogin %s attack=%d" % [stats, msg.attack])
		online = true
		logged_in.emit(msg)
	elif online and _protocol == "ReqMatch" and msg.has("status"):
		_log("收到下行 protocol=RespMatch %s phase=%d" % [stats, msg.status.phase])
		match_status.emit(msg.status)
	elif online and _protocol == "ReqGetMatch" and msg.has("info"):
		_log("收到下行 protocol=RespGetMatch %s phase=%d" % [stats, msg.info.phase])
		match_info.emit(msg.info)
	elif online and _protocol == "ReqChallenge" and msg.get("stage") == _stage:
		_log("收到下行 protocol=RespChallenge %s battle_id=%s stage=%d won=%s rounds=%d" % [
			stats, msg.battle_id, msg.stage, msg.won, msg.rounds.size()])
		battle_received.emit(msg)
	else:
		_disconnect("收到与请求不匹配的响应")


func _network_failure(reason: String) -> void:
	# 登出请求从发送开始即终止重连资格，即使回包丢失也不能重新登录。
	if _protocol == "ReqLogout":
		_disconnect("")
		return
	if _socket != null and _socket.get_ready_state() == WebSocketPeer.STATE_CLOSED and _socket.get_close_code() == SESSION_REPLACED:
		_disconnect("账号已在其他设备登录")
		return
	if _player_id.is_empty():
		_disconnect(reason)
		return
	if _attempt >= RETRY_SECONDS.size():
		_disconnect("重连失败，请检查网络后重新登录")
		return
	# 只重新登录。旧连接上可能已经执行的挑战不能自动重发。
	_clear_connection()
	var delay: int = RETRY_SECONDS[_attempt]
	_attempt += 1
	_retry_at = Time.get_ticks_msec() + delay * 1000
	_log("%s，%d 秒后重连 attempt=%d/%d" % [reason, delay, _attempt, RETRY_SECONDS.size()])
	reconnecting.emit(_attempt, RETRY_SECONDS.size())


func _clear_connection() -> void:
	if _socket != null and _socket.get_ready_state() != WebSocketPeer.STATE_CLOSED:
		_socket.close()
	_socket = null
	_seq = 0
	_stage = 0
	_protocol = ""
	_deadline = 0
	online = false


func _disconnect(reason: String) -> void:
	_log("连接结束 seq=%d reason=%s" % [_seq, reason])
	_clear_connection()
	_retry_at = 0
	_attempt = 0
	_account = ""
	_epoch = ""
	_player_id = ""
	_seen_notices.clear()
	if reason.is_empty():
		logged_out.emit()
	else:
		failed.emit(reason)


func _exit_tree() -> void:
	if _socket != null:
		_log("客户端退出，关闭连接")
		_socket.close()
