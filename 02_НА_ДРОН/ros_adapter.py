"""Связь с ROS 1, сервисами Clover и сообщениями MAVROS на борту. Длительности операций считаются по
монотонным часам.
"""

import logging
import math
import os
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path


def initialize_ros_clock(rospy, require_sim_time=False, timeout=30.0, *, require_wall_time=False):
    """Принимает модуль rospy, режим часов и время ожидания в секундах. Инициализирует узел и
    возвращает True при использовании времени симулятора.
    """
    # Источник времени выбирается до инициализации узла. Глобальный параметр ROS программа не меняет.
    if require_sim_time and require_wall_time:
        raise ValueError("Выбран несовместимый режим времени исполнителя.")
    if require_wall_time and rospy.get_param("/use_sim_time", False) is not False:
        raise RuntimeError("DC-ENV-003: Для реального Clover требуется обычное время ROS. "
                           "Параметр /use_sim_time не изменён; проверьте выбранный профиль.")
    if require_sim_time and not rospy.core.is_initialized():
        deadline = time.monotonic() + timeout
        while True:
            if rospy.is_shutdown():
                raise RuntimeError("Запуск исполнителя остановлен.")
            try:
                if rospy.get_param("/use_sim_time", False) is True:
                    break
            except Exception:
                # Главный узел ROS может ещё запускаться.
                pass
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError("Ожидается Gazebo: параметр /use_sim_time ещё не включён. "
                                   "Служба повторит запуск автоматически.")
            time.sleep(min(0.5, remaining))
    if not rospy.core.is_initialized():
        rospy.init_node("ai_persistent_executor", anonymous=False, disable_signals=True)
    clock_parameter = rospy.get_param("/use_sim_time", False)
    mode = clock_parameter is True
    if require_sim_time and (not mode or rospy.rostime.is_wallclock()):
        raise RuntimeError("ROS запущен с неверным источником времени. "
                           "Нужен новый запуск исполнителя после запуска Gazebo.")
    if require_wall_time and (clock_parameter is not False or not rospy.rostime.is_wallclock()):
        raise RuntimeError("DC-ENV-003: Источник времени ROS не соответствует реальному Clover. "
                           "Настройки ROS не изменены; проверьте выбранный профиль.")
    return mode


def _number(value):
    """JSON передаёт неизвестные или неконечные значения как null."""
    if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
        return value
    return None


def _stamp(message):
    """Метка самого сообщения, без подстановки текущего времени на месте пропуска."""
    try:
        stamp = _number(message.header.stamp.to_sec())
    except (AttributeError, TypeError, ValueError, OverflowError):
        return None
    return stamp if stamp is not None and stamp > 0 else None


def _delta(now, then):
    return _number(now - then) if now is not None and then is not None else None


def _map_coordinates(pose):
    """Возвращает позицию и курс ENU в радианах из PoseStamped в системе map."""
    position, q = pose.position, pose.orientation
    if any(_number(v) is None for v in (position.x, position.y, position.z, q.x, q.y, q.z, q.w)):
        raise ValueError("Неконечные координаты или ориентация MAVROS.")
    norm2 = q.x*q.x + q.y*q.y + q.z*q.z + q.w*q.w
    if not 0.99 <= norm2 <= 1.01:
        raise ValueError("Недостоверный кватернион ориентации MAVROS.")
    yaw = math.atan2(2*(q.w*q.z + q.x*q.y), norm2 - 2*(q.y*q.y + q.z*q.z))
    return {"x": position.x, "y": position.y, "z": position.z, "yaw": yaw}


_COORDINATES = ("x", "y", "z", "yaw")


class ROSAdapter:
    """Адаптер Clover. Предоставляет снимки состояния, команды через сервисы и сохранение фотографий."""
    def __init__(self, photo_dir, service_timeout=0.8, camera_topic="/main_camera/image_raw",
                 *, require_sim_time=False, require_wall_time=False):
        """Получает каталог фото, тайм-аут в секундах, канал камеры и режим времени. Создаёт подписки
        ROS и запускает опрос состояния.
        """
        import rospy
        from clover import srv
        from std_srvs.srv import Trigger
        from mavros_msgs.msg import State, ExtendedState
        from geometry_msgs.msg import PoseStamped, PoseWithCovarianceStamped

        # Каталог хранит готовые снимки. service_timeout задаёт базовое ожидание ответа сервиса в
        # секундах.
        self.rospy, self.photo_dir = rospy, Path(photo_dir)
        self.service_timeout, self.camera_topic = service_timeout, camera_topic
        self.photo_dir.mkdir(parents=True, exist_ok=True)
        self._use_sim_time = initialize_ros_clock(rospy, require_sim_time=require_sim_time,
                                                 require_wall_time=require_wall_time)
        self._gazebo_land_recovery = require_sim_time and self._use_sim_time
        self._lock, self._rpc_lock = threading.RLock(), threading.RLock()
        self._pending = {}
        self._land_evidence = None
        self._stop = threading.Event()
        self.on_late_motion = None
        self.cancel_event = None
        self.motion_uncertain = False
        self.motion_uncertain_reason = None

        # Счётчики независимы от частоты опроса snapshot() и не сбрасываются вместе с часами Gazebo.
        self._sample_seq = self._aruco_seq = self._state_seq = self._extended_seq = 0
        self._report_timing = require_wall_time
        self._last_clock = None
        self._epoch = 0
        self._reset_measurements()
        # TF нужен только для пересчёта точки взлёта. Координаты ArUco выдаёт сам Clover.
        self._tf_listener = self._tf_buffer = None
        try:
            import tf2_ros
            from geometry_msgs.msg import PointStamped
            from tf2_geometry_msgs import do_transform_point
            self._point_type, self._transform_point = PointStamped, do_transform_point
            buffer = tf2_ros.Buffer()
            self._tf_listener = tf2_ros.TransformListener(buffer)
            self._tf_buffer = buffer
        except Exception as exc:
            logging.getLogger("drone.executor").warning("Недоступен TF для точки взлёта: %s", exc)
        self._telemetry_srv = rospy.ServiceProxy("get_telemetry", srv.GetTelemetry)
        self._aruco_srv = rospy.ServiceProxy("get_telemetry", srv.GetTelemetry)
        self._navigate_srv = rospy.ServiceProxy("navigate", srv.Navigate)
        self._position_srv = rospy.ServiceProxy("set_position", srv.SetPosition)
        self._land_srv = rospy.ServiceProxy("land", Trigger)
        self._led_srv = rospy.ServiceProxy("led/set_effect", srv.SetLEDEffect)
        self._subscriptions = [
            rospy.Subscriber("/mavros/state", State, self._on_state, queue_size=1),
            rospy.Subscriber("/mavros/extended_state", ExtendedState, self._on_extended, queue_size=1),
            rospy.Subscriber("/mavros/local_position/pose", PoseStamped, self._on_pose, queue_size=1),
            rospy.Subscriber("aruco_map/pose", PoseWithCovarianceStamped, self._on_aruco_pose, queue_size=1),
        ]
        self._thread = threading.Thread(target=self._sample_loop, daemon=True)
        self._aruco_thread = threading.Thread(target=self._aruco_loop, daemon=True)
        self._thread.start()
        self._aruco_thread.start()

    def close(self):
        """Останавливает опрос и отписывается от тем ROS."""
        self._stop.set()
        self._thread.join(timeout=self.service_timeout + 0.5)
        self._aruco_thread.join(timeout=self.service_timeout + 0.5)
        for subscription in self._subscriptions:
            subscription.unregister()
        if hasattr(self._tf_listener, "unregister"):
            self._tf_listener.unregister()

    def _reset_measurements(self):
        """Начало сеанса или перезапуск времени Gazebo. Старые измерения к новому миру не относятся."""
        self._epoch += 1
        self._state = self._extended = None
        self._state_stamp = self._extended_stamp = None
        self._state_at = self._extended_at = self._pose_at = self._sample_at = None
        self._state_ros_at = self._extended_ros_at = None
        self._pose_stamp = self._service_pose_stamp = None
        self._received_stamp = self._received_ros = self._received_at = None
        self._native_pose = False
        self._map_pose = None
        self._reset_aruco_pose()
        self._position_fault = None
        self._cache = dict.fromkeys(_COORDINATES + ("connected", "armed"))

    def _clock(self):
        """Вызывается под _lock, чтобы смена эпохи сбрасывала все каналы одновременно."""
        now = _number(self.rospy.get_time())
        if now is not None:
            if self._use_sim_time and self._last_clock is not None and now < self._last_clock - 0.001:
                self._reset_measurements()
                if hasattr(self._tf_buffer, "clear"):
                    self._tf_buffer.clear()
            self._last_clock = now
        return now

    def _on_state(self, message):
        """Сохраняет подтверждение связи и состояния моторов."""
        with self._lock:
            now = self._clock()
            stamp = _stamp(message)
            if stamp is None or (self._state_stamp is not None and stamp <= self._state_stamp):
                # Уведомление об обрыве связи может не содержать новой метки.
                # Оно меняет индикацию, но не подтверждает завершение манёвра.
                if getattr(message, "connected", None) is False:
                    self._state = message
                return
            self._state, self._state_stamp = message, stamp
            self._state_at, self._state_ros_at = time.monotonic(), now
            self._state_seq += 1

    def _on_extended(self, message):
        """Фазу посадки подтверждает отдельный поток ExtendedState."""
        with self._lock:
            now = self._clock()
            stamp = _stamp(message)
            if stamp is None or (self._extended_stamp is not None and stamp <= self._extended_stamp):
                return
            self._extended, self._extended_stamp = message, stamp
            self._extended_at, self._extended_ros_at = time.monotonic(), now
            self._extended_seq += 1

    def _on_pose(self, message):
        """Учитывает только разные метки измерений. Ожидание в одной точке допустимо."""
        with self._lock:
            ros_time = self._clock()
            stamp = _stamp(message)
            now = time.monotonic()
            self._received_stamp, self._received_ros, self._received_at = stamp, ros_time, now
            if stamp is None:
                self._position_fault = "Нет метки измерения положения MAVROS."
                return
            if self._pose_stamp is not None and stamp <= self._pose_stamp:
                return
            frame = getattr(message.header, "frame_id", "").lstrip("/")
            if frame == "map":
                try:
                    self._map_pose = _map_coordinates(message.pose)
                except (AttributeError, TypeError, ValueError, OverflowError) as exc:
                    self._position_fault = str(exc)
                    return
                self._native_pose = True
                self._sample_seq += 1
            elif self._native_pose:
                # После выбора map нельзя незаметно подменить её другой системой координат.
                self._position_fault = "Система координат MAVROS изменилась, ожидается map."
                return
            # При другой исходной системе перевод в map выполняет сервис Clover.
            self._pose_stamp, self._pose_at = stamp, now
            self._position_fault = None

    def _rpc(self, name, function, timeout=None, motion=False, cancel_event=None, **kwargs):
        """Вызывает сервис function с параметрами kwargs, учитывая название, тайм-аут в секундах, тип
        операции и отмену. Возвращает ответ ROS либо вызывает исключение.
        """
        # Сервис выполняется отдельно, поэтому обмен с пультом и наблюдение продолжаются во время
        # ожидания.
        done = threading.Event()
        waiter_finished = False
        uncertain = False
        outcome = {}
        with self._rpc_lock:
            if name in self._pending:
                raise RuntimeError("Предыдущий ROS-вызов ещё не завершён: " + name)
            self._pending[name] = motion

        def finish_locked():
            # Регистрируем завершение один раз, когда получили и ответ, и итог ожидания.
            """Согласует ожидание и завершение текущего вызова под блокировкой. Возвращает обработчик
            позднего ответа или None.
            """
            if not waiter_finished or not done.is_set():
                return None
            del self._pending[name]
            if not motion:
                return None
            evidence = getattr(self, "_land_evidence", None)
            if type(getattr(outcome.get("result"), "success", None)) is not bool:
                # Ошибка транспорта не доказывает, что команда не была доставлена. Поздняя посадка не
                # подтверждает результат другого запроса.
                if evidence is None:
                    self._land_evidence = evidence = {"waiting": 0, "failure": None}
                evidence["failure"] = "Нет подтверждённого ответа ROS-сервиса движения: " + name
            if not uncertain:
                return None
            callback = self.on_late_motion
            if not callable(callback):
                evidence["failure"] = "Отсутствует обработчик позднего ответа ROS."
                evidence["waiting"] -= 1
                return None
            return callback

        def notify(callback):
            """Получает обработчик callback и вызывает его после освобождения блокировки. Обновляет
            счётчик ожидающих ответов, возвращает None.
            """
            if callback is None:
                return
            # Обработчик получает собственную блокировку исполнителя. Вызываем его вне _rpc_lock,
            # сохраняя запрет на восстановление до возврата.
            completed = False
            try:
                callback()
                completed = True
            except Exception:
                logging.getLogger("drone.executor").exception("Ошибка обработки позднего ответа ROS-сервиса %s", name)
            finally:
                with self._rpc_lock:
                    evidence = self._land_evidence
                    if not completed:
                        evidence["failure"] = "Обработчик позднего ответа ROS не завершился успешно."
                    evidence["waiting"] -= 1

        def call():
            """Вызывает переданный сервис в отдельном потоке и передаёт ответ или исключение ожидающему
            коду через outcome. Возвращает None.
            """
            try:
                outcome["result"] = function(**kwargs)
            except Exception as exc:
                outcome["error"] = exc
            finally:
                with self._rpc_lock:
                    done.set()
                    callback = finish_locked()
                notify(callback)

        started = time.monotonic()
        # Аргумент timeout переопределяет стандартный интервал ожидания текущего сервиса, с.
        duration = timeout if timeout is not None else self.service_timeout
        deadline = started + duration
        threading.Thread(target=call, daemon=True).start()
        interrupted = False
        while not done.is_set():
            if cancel_event is not None and cancel_event.is_set():
                interrupted = True
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            # Проверяем прерывание с интервалом до 0,05 с.
            done.wait(min(0.05, remaining))
        reason = None
        with self._rpc_lock:
            waiter_finished = True
            if interrupted or not done.is_set():
                elapsed = time.monotonic() - started
                prefix = "Ожидание ROS-сервиса прервано" if interrupted else "Тайм-аут ROS-сервиса"
                reason = "{}: {} ({:.3f} с; предел {:.3f} с)".format(prefix, name, elapsed, duration)
                if motion:
                    uncertain = True
                    if getattr(self, "_land_evidence", None) is None:
                        unknown = "Причина прежней неопределённости неизвестна." if self.motion_uncertain else None
                        self._land_evidence = {"waiting": 0, "failure": unknown}
                    self._land_evidence["waiting"] += 1
                    if name != "land":
                        self._land_evidence["failure"] = "Не подтверждено движение ROS-сервиса " + name
                    self.motion_uncertain = True
                    if not getattr(self, "motion_uncertain_reason", None):
                        self.motion_uncertain_reason = reason
            callback = finish_locked()
        notify(callback)
        if reason is not None:
            raise RuntimeError(reason)
        if "error" in outcome:
            raise RuntimeError("Ошибка ROS-сервиса {}: {}".format(name, outcome["error"]))
        return outcome["result"]

    def pending_motion(self):
        """Возвращает True, если выполнение хотя бы одного полётного вызова ещё не подтверждено."""
        with self._rpc_lock:
            return any(self._pending.values())

    def land_recovery_reason(self):
        """По истории ответов LAND в текущем симуляторе возвращает причину запрета восстановления или
        None.
        """
        with self._rpc_lock:
            if (getattr(self, "_gazebo_land_recovery", None) is not True
                    or getattr(self, "_use_sim_time", None) is not True):
                return "Восстановление после позднего ответа LAND доступно только в Gazebo."
            evidence = getattr(self, "_land_evidence", None)
            if not self.motion_uncertain or evidence is None:
                return "Нет подтверждённой истории неопределённости LAND."
            if evidence["failure"]:
                return evidence["failure"]
            if evidence["waiting"] or self.pending_motion():
                return "Дождитесь завершения всех ROS-вызовов движения и обработки позднего ответа LAND."
            return None

    def clear_settled_land(self, commit):
        """Принимает функцию фиксации результата commit, проверяет завершение вызовов и очищает
        неопределённость после записи. Возвращает None.
        """
        with self._rpc_lock:
            reason = self.land_recovery_reason()
            if reason:
                raise RuntimeError(reason)
            commit()
            self._land_evidence = None
            self.motion_uncertain_reason = None
            self.motion_uncertain = False

    @staticmethod
    def _success(response, name):
        """Принимает ответ и имя сервиса. Возвращает True при явном успехе, иначе вызывает исключение с
        причиной.
        """
        if getattr(response, "success", False) is not True:
            raise RuntimeError("{}: {}".format(name, getattr(response, "message", "команда отклонена")))
        return True

    def _sample_loop(self):
        """Опрашивает Clover для координат map и диагностики связи."""
        while not self._stop.is_set() and not self.rospy.is_shutdown():
            with self._lock:
                epoch, stamp = self._epoch, self._pose_stamp
            try:
                sample = self._rpc("get_telemetry", self._telemetry_srv, frame_id="map")
                self._accept_service_sample(sample, epoch, stamp)
            except Exception as exc:
                # Не затираем последний ответ при временной недоступности сервиса.
                logging.getLogger("drone.executor").debug("get_telemetry: %s", exc)
            self._stop.wait(0.1)

    def _accept_service_sample(self, sample, epoch, stamp):
        """Новый вызов get_telemetry сам по себе не доказывает обновление позиции."""
        coordinates = {key: _number(getattr(sample, key, None)) for key in _COORDINATES}
        with self._lock:
            if epoch != self._epoch:
                return
            self._cache = coordinates
            for key in ("connected", "armed"):
                value = getattr(sample, key, None)
                self._cache[key] = value if isinstance(value, bool) else None
            self._sample_at = time.monotonic()
            if self._native_pose or None in coordinates.values():
                return
            # В некоторых конфигурациях только Clover преобразует позу в map.
            # Метку берём из PoseStamped, принятого до запроса в сервис.
            if stamp is not None and stamp != self._service_pose_stamp:
                self._service_pose_stamp = stamp
                self._sample_seq += 1

    def _reset_aruco_pose(self, since=None):
        self._aruco_pose = self._aruco_at = None
        self._aruco_fault = "Ожидается распознавание карты ArUco."
        self._aruco_stamp = self._pose_stamp
        self._detection_stamp = self._used_detection_stamp = since
        self._detection_time = self._used_detection_time = None

    def reset_aruco(self):
        """После взлёта нужен новый кадр карты. Запоздалые кадры и ответы Clover не подходят."""
        with self._lock:
            now = self._clock()
            if self._detection_stamp is not None and (now is None or self._detection_stamp > now):
                now = self._detection_stamp
            self._reset_aruco_pose(now)

    def _on_aruco_pose(self, message):
        """Поза карты публикуется в системе камеры. Для привязки нужен только штамп кадра."""
        with self._lock:
            now = self._clock()
            stamp = _stamp(message)
            # После сброса времени Gazebo может прийти кадр из предыдущего мира.
            if stamp is None or (self._use_sim_time and now is not None and stamp > now):
                return
            if self._detection_stamp is None or stamp > self._detection_stamp:
                self._detection_stamp = stamp
                self._detection_time = message.header.stamp

    def _new_aruco_pair(self, epoch, stamp, detection):
        """Для одного подтверждения нужны и новая поза MAVROS, и новое распознавание карты."""
        return (epoch == self._epoch and stamp is not None and detection is not None
                and (self._aruco_stamp is None or stamp > self._aruco_stamp)
                and (self._used_detection_stamp is None or detection > self._used_detection_stamp))

    def _aruco_loop(self):
        """Отдельный прокси и поток не задерживают чтение map, пока Clover ищет карту."""
        while not self._stop.is_set() and not self.rospy.is_shutdown():
            with self._lock:
                epoch, stamp, detection = self._epoch, self._pose_stamp, self._detection_stamp
                detection_time = self._detection_time
                ready = self._new_aruco_pair(epoch, stamp, detection)
            if ready:
                try:
                    sample = self._rpc("get_telemetry/aruco_map", self._aruco_srv, frame_id="aruco_map")
                    self._accept_aruco_sample(sample, epoch, stamp, detection, detection_time)
                except Exception as exc:
                    with self._lock:
                        if self._new_aruco_pair(epoch, stamp, detection):
                            self._aruco_pose = None
                            self._aruco_fault = "Нет координат Clover в aruco_map: {}".format(exc)
            self._stop.wait(0.1)

    def _accept_aruco_sample(self, sample, epoch, stamp, detection, detection_time):
        """Связываем ответ с метками, полученными до запроса Clover."""
        pose = {key: _number(getattr(sample, key, None)) for key in _COORDINATES}
        frame = (getattr(sample, "frame_id", "") or "").lstrip("/")
        with self._lock:
            if not self._new_aruco_pair(epoch, stamp, detection):
                return
            if (frame and frame != "aruco_map") or None in pose.values():
                self._aruco_pose = None
                self._aruco_fault = "Clover не выдал координаты и курс в aruco_map."
                return
            self._aruco_pose, self._aruco_stamp = pose, stamp
            self._used_detection_stamp = detection
            self._used_detection_time = detection_time
            self._aruco_at = time.monotonic()
            self._aruco_fault = None
            self._aruco_seq += 1

    def snapshot(self, frame_id="map"):
        """Возвращает копию последних измерений. Возраст нужен пульту для отображения."""
        if frame_id not in ("map", "aruco_map"):
            raise ValueError("Неизвестная система координат: {}".format(frame_id))
        with self._lock:
            ros_time = self._clock()
            now = time.monotonic()
            snap = dict(self._cache)
            native = self._native_pose
            state_connected = getattr(self._state, "connected", None)
            state_armed = getattr(self._state, "armed", None)
            if not isinstance(state_connected, bool):
                state_connected = None
            if not isinstance(state_armed, bool):
                state_armed = None

            # В режиме map отставание копии Clover не меняет состояние из MAVROS.
            clover_connected, clover_armed = snap["connected"], snap["armed"]
            if native:
                snap.update(self._map_pose)
            telemetry_connected = state_connected if native else clover_connected
            telemetry_armed = state_armed if native else clover_armed
            armed = (True if state_armed is True or telemetry_armed is True
                     else False if state_armed is False and telemetry_armed is False else None)
            connected = state_connected is True and telemetry_connected is True
            if not connected:
                connection_fault = "MAVROS или Clover не подтверждает связь с автопилотом."
            elif state_armed is None or telemetry_armed is None:
                connection_fault = "Отсутствует подтверждение состояния моторов."
            else:
                connection_fault = None

            # MAV_LANDED_STATE: 1 — на земле, 2 — в воздухе, 3 — взлёт, 4 — посадка.
            phase = getattr(self._extended, "landed_state", 0)
            landed = True if phase == 1 else False if phase in (2, 3, 4) else None
            pose_age = _delta(now, self._pose_at)
            service_age = _delta(now, self._sample_at)
            telemetry_age = pose_age if native else service_age
            if not native and pose_age is not None and service_age is not None:
                telemetry_age = max(pose_age, service_age)
            pose_ros_age = _delta(ros_time, self._pose_stamp)
            snap.update(
                frame_id=frame_id,
                connected=connection_fault is None, connection_fault=connection_fault,
                armed=armed, landed=landed, sample_seq=self._sample_seq,
                state_seq=self._state_seq, extended_seq=self._extended_seq,
                state_connected=state_connected, state_armed=state_armed,
                clover_connected=clover_connected, clover_armed=clover_armed,
                telemetry_connected=telemetry_connected, telemetry_armed=telemetry_armed,
                arm_transition=(state_armed is not None and telemetry_armed is not None
                                and state_armed != telemetry_armed),
                position_source="mavros_map_pose" if native else "clover_service",
                state_source="mavros_state" if native else "mavros_and_clover",
                position_fault=self._position_fault, ros_time=ros_time, telemetry_age=telemetry_age,
                sample_age=service_age, clover_sample_age=service_age, pose_age=pose_age,
                map_pose_age=pose_age if native else None, pose_ros_age=pose_ros_age,
                state_age=_delta(now, self._state_at), extended_state_age=_delta(now, self._extended_at),
                state_ros_age=_delta(ros_time, self._state_ros_at),
                extended_state_ros_age=_delta(ros_time, self._extended_ros_at),
                motion_uncertain=self.motion_uncertain,
                motion_uncertain_reason=self.motion_uncertain_reason,
            )
            if frame_id == "aruco_map":
                # Состояние моторов, связь и посадка общие. Координаты map сюда не попадают.
                fault = self._position_fault or self._aruco_fault
                snap.update(dict.fromkeys(_COORDINATES) if fault else self._aruco_pose)
                age = _delta(now, self._aruco_at)
                snap.update(position_source="clover_aruco_map", position_fault=fault,
                            sample_seq=self._aruco_seq, sample_age=age, clover_sample_age=age,
                            telemetry_age=max(age, pose_age) if age is not None and pose_age is not None else age)
            if self._report_timing:
                snap["pose_timing"] = {
                    "code": ("invalid_pose" if self._position_fault else
                             "waiting" if self._pose_stamp is None else "ok"),
                    "reason": self._position_fault,
                    "stamp": self._received_stamp, "received_ros": self._received_ros,
                    "ros_minus_stamp": _delta(self._received_ros, self._received_stamp),
                    "since_received_s": _delta(now, self._received_at),
                    "since_accepted_s": pose_age,
                    "current_ros_minus_last_accepted": pose_ros_age,
                    "last_accepted_stamp": self._pose_stamp,
                }
            return snap

    def aruco_home(self, home):
        """Переводит старт и его направление в aruco_map одним преобразованием TF."""
        if self._tf_buffer is None or home is None:
            return None
        try:
            # Не используем оставшийся в TF кадр с земли или из предыдущего взлёта.
            with self._lock:
                detection_time = self._used_detection_time
            if detection_time is None:
                return None
            transform = self._tf_buffer.lookup_transform("aruco_map", "map", detection_time)

            def project(x, y):
                point = self._point_type()
                point.header.frame_id = "map"
                point.point.x, point.point.y, point.point.z = x, y, home["z"]
                return self._transform_point(point, transform).point

            start = project(home["x"], home["y"])
            # Вторая точка на метр впереди задаёт начальный курс в системе маркеров.
            front = project(home["x"] + math.cos(home["yaw"]), home["y"] + math.sin(home["yaw"]))
            dx, dy = front.x - start.x, front.y - start.y
            if (any(_number(v) is None for v in (start.x, start.y, start.z, dx, dy))
                    or math.hypot(dx, dy) < 1e-6):
                return None
            return dict(x=start.x, y=start.y, z=start.z, yaw=math.atan2(dy, dx))
        except Exception as exc:
            logging.getLogger("drone.executor").debug("TF map → aruco_map: %s", exc)
            return None

    def navigate(self, x, y, z, yaw, speed, auto_arm=False, frame_id="map"):
        # Ожидание ответа сервиса, с. Включение моторов требует отдельного интервала до 15 с,
        # последующее движение — до 2 с.
        """Получает X, Y, Z в метрах, курс в радианах, скорость в м/с и признак автовключения.
        Возвращает True при принятии цели сервисом.
        """
        return self._success(self._rpc("navigate", self._navigate_srv, motion=True,
            timeout=15.0 if auto_arm else 2.0, cancel_event=self.cancel_event,
            x=x, y=y, z=z, yaw=yaw, speed=speed, frame_id=frame_id, auto_arm=auto_arm), "navigate")

    def hold(self, snapshot):
        # Фиксируем положение в системе карты без повторного включения моторов. Тайм-аут ответа — 2 с.
        """Задаёт текущие координаты и курс из snapshot для удержания. Возвращает True при
        подтверждении сервиса.
        """
        return self._success(self._rpc("set_position", self._position_srv, motion=True, timeout=2.0,
            x=snapshot["x"], y=snapshot["y"], z=snapshot["z"], yaw=snapshot["yaw"],
            frame_id=snapshot.get("frame_id", "map"), auto_arm=False), "set_position")

    def land(self):
        # На ответ сервиса отводится 4 с. Завершение посадки контролируется отдельно.
        """Запрашивает посадку без аргументов. Возвращает True при принятии команды, фактическое
        приземление подтверждается телеметрией.
        """
        return self._success(self._rpc("land", self._land_srv, motion=True, timeout=4.0), "land")

    def led(self, rgb):
        """Принимает три целых канала RGB от 0 до 255. Возвращает True при подтверждении сервиса
        светодиодов.
        """
        return self._success(self._rpc("led/set_effect", self._led_srv,
            effect="fill", r=rgb[0], g=rgb[1], b=rgb[2]), "led/set_effect")

    def camera(self):
        """Получает кадр с настроенной камеры и сохраняет PNG. Возвращает путь к полностью записанному
        снимку.
        """
        import cv2
        from cv_bridge import CvBridge
        from sensor_msgs.msg import Image

        # Ожидание кадра — 5 с, общее ожидание ответа — 5,5 с.
        frame = self._rpc("camera", lambda: self.rospy.wait_for_message(
            self.camera_topic, Image, timeout=5.0), timeout=5.5)
        picture = CvBridge().imgmsg_to_cv2(frame, desired_encoding="bgr8")
        # Метка UTC содержит микросекунды. Уникальный суффикс не даёт перезаписать другой снимок.
        filename = "shot_{}_{}.png".format(datetime.utcnow().strftime("%Y%m%dT%H%M%S_%f"), uuid.uuid4().hex[:8])
        path = self.photo_dir / filename
        # Передатчик замечает только окончательное имя. Временный файл получает его после успешного
        # сохранения.
        temporary = self.photo_dir / (".capture_" + uuid.uuid4().hex + ".png")
        try:
            if not cv2.imwrite(str(temporary), picture):
                raise RuntimeError("Не удалось сохранить снимок камеры.")
            os.replace(str(temporary), str(path))
        finally:
            if temporary.exists():
                temporary.unlink()
        return str(path)
