"""Бортовой исполнитель заданий и журнал доставки. После последнего шага без явной посадки Clover
продолжает удерживать заданную точку.
"""

import json
import logging
import math
import sqlite3
import threading
import time
import uuid
from pathlib import Path

from drone_core import DEFAULT_LIMITS, ValidationError, from_ros_pose, to_ros_pose, validate_plan


LOG = logging.getLogger("drone.executor")


class FlightError(RuntimeError):
    """Общая ошибка выполнения полётного задания."""


class Cancelled(FlightError):
    """Задание прервано с сохранением причины остановки."""


class TelemetryUnavailable(FlightError):
    """Невозможно получить достоверное измерение. Статус команды движения проверяется отдельно."""


class ControlSuperseded(FlightError):
    """Новая команда с приоритетом заменила прежнюю до получения ответа."""


class PlanRejected(FlightError):
    """План отклонён до обращения к сервису движения."""


class ExecutorJournal:
    """Журнал SQLite фиксирует получение задания до подтверждения. Повторный запуск известного
    идентификатора запрещён.
    """

    def __init__(self, path):
        """Открывает базу по пути path и подготавливает таблицы. Незавершённые задания прошлого
        процесса помечает как прерванные.
        """
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.db = sqlite3.connect(str(path), check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS jobs
              (id TEXT PRIMARY KEY, status TEXT NOT NULL, detail TEXT, step INTEGER);
            CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS outbox
              (id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS controls
              (id TEXT PRIMARY KEY, status TEXT NOT NULL, detail TEXT);
        """)
        self.db.execute("UPDATE jobs SET status='failed', detail=? "
                        "WHERE status IN ('received','running')",
                        ("Исполнитель перезапущен; повторное выполнение запрещено.",))
        self.db.execute("UPDATE controls SET status='failed', detail=? WHERE status='running'",
                        ("Исполнитель перезапущен до подтверждения команды.",))
        self.db.commit()
        if self.get_meta("executor_id") is None:
            self.set_meta("executor_id", str(uuid.uuid4()))

    def get_meta(self, key):
        """По ключу key возвращает значение метаданных или None, если такой записи нет."""
        with self.lock:
            row = self.db.execute("SELECT value FROM metadata WHERE key=?", (key,)).fetchone()
            return json.loads(row[0]) if row else None

    def set_meta(self, key, value):
        """Сохраняет значение value в формате JSON по ключу key. Возвращает None."""
        with self.lock, self.db:
            self.db.execute("INSERT OR REPLACE INTO metadata(key,value) VALUES(?,?)",
                            (key, json.dumps(value)))

    def claim(self, mission_id):
        """Резервирует идентификатор задания и возвращает True только при первой записи."""
        with self.lock, self.db:
            return self.db.execute("INSERT OR IGNORE INTO jobs(id,status) VALUES(?,'received')",
                                   (mission_id,)).rowcount == 1

    def get(self, mission_id):
        """Получает идентификатор задания и возвращает запись словарём или None."""
        with self.lock:
            row = self.db.execute("SELECT * FROM jobs WHERE id=?", (mission_id,)).fetchone()
            return dict(row) if row else None

    def update(self, mission_id, status, detail=None, step=None):
        """Сохраняет для задания статус, пояснение и номер шага с нуля. Возвращает None."""
        with self.lock, self.db:
            self.db.execute("UPDATE jobs SET status=?,detail=?,step=? WHERE id=?",
                            (status, detail, step, mission_id))

    def queue_event(self, payload):
        """Записывает событие payload в очередь доставки пульту. Возвращает None."""
        with self.lock, self.db:
            self.db.execute("INSERT INTO outbox(payload) VALUES(?)", (json.dumps(payload),))

    def next_event(self):
        """Возвращает пару из номера и содержимого старейшего события либо None для пустой очереди."""
        with self.lock:
            row = self.db.execute("SELECT id,payload FROM outbox ORDER BY id LIMIT 1").fetchone()
            return (row[0], json.loads(row[1])) if row else None

    def finish_event(self, event_id):
        """Удаляет обработанное событие по номеру event_id. Возвращает None."""
        with self.lock, self.db:
            self.db.execute("DELETE FROM outbox WHERE id=?", (event_id,))

    def control(self, control_id):
        """По идентификатору управляющей команды возвращает её запись или None."""
        with self.lock:
            row = self.db.execute("SELECT * FROM controls WHERE id=?", (control_id,)).fetchone()
            return dict(row) if row else None

    def claim_control(self, control_id):
        """Резервирует идентификатор управления и возвращает True при первом приёме."""
        with self.lock, self.db:
            return self.db.execute("INSERT OR IGNORE INTO controls(id,status) VALUES(?,'running')",
                                   (control_id,)).rowcount == 1

    def finish_control(self, control_id, status, detail):
        """Записывает статус управления и пояснение по идентификатору команды. Возвращает None."""
        with self.lock, self.db:
            self.db.execute("UPDATE controls SET status=?,detail=? WHERE id=?",
                            (status, detail, control_id))

    def complete_recovery(self, control_id, detail):
        """Одной транзакцией сбрасывает точку старта и сохраняет квитанцию восстановления по
        control_id. Возвращает None.
        """
        with self.lock, self.db:
            self.db.execute("INSERT OR REPLACE INTO metadata(key,value) VALUES('home','null')")
            self.db.execute("UPDATE controls SET status='completed',detail=? WHERE id=?",
                            (detail, control_id))

    def close(self):
        """Закрывает базу этого журнала. Возвращает None."""
        with self.lock:
            self.db.close()


def angle_error(a, b):
    """Получает два угла в радианах. Возвращает наименьшее по модулю расхождение в радианах."""
    return abs((a - b + math.pi) % (2 * math.pi) - math.pi)


class FlightExecutor:
    """Выполняет одно задание и согласует его с фоновым контролем и командами оператора."""

    def __init__(self, adapter, journal, limits=DEFAULT_LIMITS, clock=time.monotonic,
                 sleeper=time.sleep, validator=validate_plan, event_sink=None, auto_recovery=True):
        """Привязывает борт к журналу. Интервалы измеряются независимо от часов ROS."""
        self.adapter, self.journal, self.limits = adapter, journal, limits
        self.clock, self.sleep, self.validator = clock, sleeper, validator
        self.event_sink = event_sink or (lambda payload: None)
        self.auto_recovery = auto_recovery
        self.session_id = str(uuid.uuid4())
        self.recovery_epoch = str(uuid.uuid4())
        self.executor_id = journal.get_meta("executor_id")
        # После включения нельзя считать точку старого сеанса началом нового полёта.
        self.home = None
        self.start_id = self.session_id
        self._aruco_home = None
        self.lock = threading.RLock()
        self.command_lock = threading.Lock()
        self.cancel = threading.Event()
        self.adapter.cancel_event = self.cancel
        self.shutdown_event = threading.Event()
        self.worker = self.control_worker = None
        self._control_threads = set()
        self.active_id = self.current_step = self.phase = None
        self.reserved_generations = {}
        self.control_generation = 0
        self.safety_action = "HOLD"
        self.last_link = self.clock()
        self.link_interrupted = False
        self.error = self.latched_error = self.stop_reason = self.stop_cause = None
        self.last_ros_time = None
        self._gazebo_reset_seen = False
        self._reset_recovery_block_reason = None
        self._reset_recovery_window()
        if hasattr(adapter, "on_late_motion"):
            adapter.on_late_motion = self._late_motion

    def _limit(self, key, default):
        if isinstance(self.limits, dict):
            return self.limits.get(key, default)
        return getattr(self.limits, key, default)

    def _raw_snapshot(self, frame_id=None):
        """При подтверждении манёвра читаем только систему координат отправленной цели."""
        with self.lock:
            result = dict(self.adapter.snapshot(frame_id or "map"))
            if frame_id is None and self.phase != "TAKING_OFF" and self._airborne(result):
                aruco = self._raw_snapshot("aruco_map")
                if self._aruco_home is not None:
                    return aruco
                result["aruco_pending"] = True
                result["start_tf_pending"] = self._has_position(aruco) and self.home is not None
            home = self.home
            if result["frame_id"] == "aruco_map":
                # Привязка однократная. Последующие кадры меняют позу дрона, но не ноль.
                if (self._aruco_home is None and home is not None
                        and self._has_position(result) and self._airborne(result)):
                    self._aruco_home = self.adapter.aruco_home(home)
                home = self._aruco_home
            result.update(home=home, session_id=self.session_id, recovery_epoch=self.recovery_epoch)
        return result

    def _start_coordinates(self, snap):
        """Снимок для пульта и планировщика. Сервисы удержания используют исходный снимок ROS."""
        origin = snap["home"]
        snap.update(xy_frame="takeoff", start_id=self.start_id, launch_pose=None, home=None)
        if self._grounded(snap) and self.phase != "TAKING_OFF" and self._has_position(snap):
            # До взлёта показываем будущий ноль. Сохраняем исходную позу для проверки плана.
            origin = {k: snap[k] for k in ("x", "y", "z", "yaw")}
            snap["launch_pose"] = origin
        elif origin is not None:
            snap["home"] = dict(x=0.0, y=0.0, z=origin["z"])
        if origin is not None and self._has_position(snap):
            snap.update(from_ros_pose(snap, origin))
        else:
            snap.update(x=None, y=None, yaw=None)
            if origin is None and self._airborne(snap):
                snap["position_fault"] = "Нет привязки к точке взлёта текущего полёта."
                snap["start_missing"] = self.home is None

    @staticmethod
    def _has_position(snap):
        return (snap.get("connected") is True and not snap.get("position_fault")
                and all(type(snap.get(k)) in (int, float) and math.isfinite(snap[k])
                        for k in ("x", "y", "z", "yaw")))

    @staticmethod
    def _grounded(snap):
        return (snap.get("connected") is True
                and snap.get("landed") is True and snap.get("armed") is False)

    @staticmethod
    def _airborne(snap):
        return (snap.get("connected") is True
                and snap.get("landed") is False and snap.get("armed") is True)

    def snapshot(self, frame_id=None):
        """Состояние для пульта и расчёта маршрута. Возраст измерений носит справочный характер."""
        with self.lock:
            snap = self._raw_snapshot(frame_id)
            self._start_coordinates(snap)
            uncertain = getattr(self.adapter, "motion_uncertain", False)
            if uncertain:
                self._mark_uncertain()
            if self.latched_error:
                state = "ERROR"
            elif self.phase:
                state = self.phase
            elif not self._has_position(snap):
                state = "UNKNOWN"
            elif self._grounded(snap):
                state = "GROUNDED"
            elif self._airborne(snap):
                state = "AIRBORNE"
            else:
                state = "UNKNOWN"
            reason = self._recovery_reason(snap)
            auto = self._auto_recovery_pending()
            snap.update(state=state, active_mission_id=self.active_id,
                        current_step=self.current_step, error=self.latched_error or self.error,
                        recovery_available=reason is None,
                        settled_land_recoverable=reason is None and bool(uncertain),
                        recovery_reason=reason or "В Gazebo подтверждены земля и выключение моторов.",
                        recovery_blocker=self._reset_recovery_block_reason,
                        auto_recovery_pending=auto,
                        auto_recovery_message=("Ожидается восстановление на земле. " + (reason or "")) if auto else None,
                        fault_cause=self.stop_cause,
                        simulator_reset_detected=self._gazebo_reset_seen)
            return snap

    def _mark_uncertain(self):
        reason = getattr(self.adapter, "motion_uncertain_reason", None) or "Результат ROS-команды неизвестен."
        self._reset_recovery_block_reason = self.latched_error = reason
        self.stop_cause = "motion_uncertain"

    def _planning_snapshot(self, frame_id=None):
        snap = self.snapshot(frame_id)
        if snap["state"] not in ("GROUNDED", "AIRBORNE"):
            raise TelemetryUnavailable(snap.get("error") or snap.get("position_fault") or "Нет положения для расчёта действия.")
        return snap

    def note_link(self):
        """Запоминает по местным часам успешный обмен с пультом и сбрасывает признак разрыва.
        Возвращает None.
        """
        with self.lock:
            self.last_link = self.clock()
            self.link_interrupted = False

    def _emit(self, event, **kwargs):
        """Добавляет к событию event идентификаторы исполнителя и передаёт поля kwargs получателю.
        Возвращает None.
        """
        payload = {"event": event, "executor_id": self.executor_id,
                   "session_id": self.session_id}
        payload.update(kwargs)
        # Сервер принимает до 2000 символов. Большая ошибка ROS не должна
        # блокировать доставку всех последующих событий из SQLite.
        if isinstance(payload.get("detail"), str):
            payload["detail"] = payload["detail"][:2000]
        self.event_sink(payload)

    def is_busy(self):
        """Предыдущая команда должна завершиться до старта нового задания."""
        with self.lock:
            return self.active_id is not None or bool(self._control_threads)

    def reserve(self, mission):
        """Принимает словарь задания и возвращает признак успешного резервирования в журнале. Движение
        ещё не начинается.
        """
        with self.lock:
            if self.is_busy():
                raise FlightError("Исполнитель занят другим заданием.")
            claimed = self.journal.claim(mission["id"])
            if claimed:
                self.reserved_generations[mission["id"]] = self.control_generation
            return claimed

    def release_reservation(self, mission_id):
        """Отзыв незапущенного задания при ошибке подтверждения на сервере."""
        with self.lock:
            self.reserved_generations.pop(mission_id, None)

    def start_reserved(self, mission):
        """После подтверждения пульта проверяет резерв mission и запускает поток задания. Возвращает
        None.
        """
        with self.lock:
            row = self.journal.get(mission["id"])
            if not row or row["status"] != "received":
                raise FlightError("Задание уже известно; повторное выполнение запрещено.")
            if self.is_busy():
                raise FlightError("Исполнитель занят.")
            if self.reserved_generations.pop(mission["id"], None) != self.control_generation:
                raise FlightError("После получения задания поступила остановка; запуск запрещён.")
            if mission.get("basis", {}).get("recovery_epoch") != self.recovery_epoch:
                raise FlightError("План подготовлен до восстановления или перезапуска. Подготовьте новый план.")
            if self.shutdown_event.is_set():
                raise FlightError("Исполнитель завершает работу.")
            self.cancel = threading.Event()
            self.adapter.cancel_event = self.cancel
            self.active_id = mission["id"]
            self.error = self.stop_reason = self.stop_cause = None
            self.safety_action = "HOLD"
            self.worker = threading.Thread(target=self._run, args=(mission,), daemon=True)
            try:
                self.worker.start()
            except Exception:
                self.active_id = self.worker = None
                raise

    def _check_cancel(self):
        """Читает признаки остановки и завершения. При отмене вызывает Cancelled, иначе возвращает
        None.
        """
        if self.cancel.is_set() or self.shutdown_event.is_set():
            raise Cancelled(self.stop_reason or self.latched_error
                            or "Задание прервано; автоматическое продолжение запрещено.")

    def _validate_before_action(self, commands, snap):
        """Проверяет команды commands по фактической телеметрии snap. Возвращает рассчитанный план либо
        вызывает PlanRejected.
        """
        try:
            return self.validator({"commands": commands}, snap, self.limits)
        except ValidationError as exc:
            raise PlanRejected(str(exc)) from exc

    def _check_preview(self, resolved, approved):
        """Сопоставляет рассчитанный и одобренный маршруты. При расхождении вызывает PlanRejected,
        иначе возвращает None.
        """
        if not approved:
            raise PlanRejected("Отсутствует подтверждённый предпросмотр маршрута.")
        if len(resolved) != len(approved):
            raise PlanRejected("План изменился после подтверждения.")
        for current, prior in zip(resolved, approved):
            if current["action"] != prior["action"]:
                raise PlanRejected("Действия изменились после подтверждения.")
            if current["frame_id"] != prior.get("frame_id") or prior.get("xy_frame") != "takeoff":
                raise PlanRejected("Система координат изменилась. Подтвердите маршрут заново.")
            if "deferred" in current or "deferred" in prior:
                if current != prior:
                    raise PlanRejected("Команды маршрута ArUco изменились после подтверждения.")
                continue
            axes = ("x", "y") if current["action"] == "LAND" else ("x", "y", "z")
            self._check_pose(current, prior, axes)

    def _check_pose(self, current, prior, axes=("x", "y", "z")):
        """Сравниваем только позы в одной и той же системе отсчёта."""
        distance = math.dist([current[k] for k in axes], [prior[k] for k in axes])
        turn = angle_error(current["yaw"], prior["yaw"])
        if (distance > self._limit("preview_position_tolerance", 0.3)
                or turn > math.radians(self._limit("preview_yaw_tolerance_deg", 10))):
            raise PlanRejected("Положение или курс изменились: обновите и подтвердите маршрут.")

    def _run(self, mission):
        """Фиксирует успех исключительно после завершения всех шагов."""
        mission_id = mission["id"]
        status, detail = "failed", "Задание не завершено."
        try:
            self._check_cancel()
            start = self._planning_snapshot()
            if any(mission["basis"].get(key) != start[key] for key in ("frame_id", "xy_frame", "start_id")):
                raise PlanRejected("Система координат изменилась. Подтвердите маршрут заново.")
            plan = self._validate_before_action(mission["commands"], start)
            approved = list(mission.get("preview", []))
            self._check_preview(plan["preview"], approved)
            self.journal.update(mission_id, "running")
            self._emit("running", mission_id=mission_id)
            commands = plan["commands"]
            for index in range(len(commands)):
                self._check_cancel()
                self.current_step = index
                self.journal.update(mission_id, "running", step=index)
                deferred = "deferred" in approved[index]
                if deferred:
                    self._emit("step", mission_id=mission_id, step=index,
                               detail="Ожидание координат карты ArUco после взлёта.")
                if commands[index]["action"] in ("GOTO", "MOVE_BODY", "ROTATE", "RETURN_HOME"):
                    # Перед манёвром нужен новый кадр карты, в том числе после WAIT.
                    self._wait(lambda s: self._airborne(s) and self._has_position(s) and s["home"] is not None,
                               frame_id="aruco_map", count=1,
                               timeout_detail="Нет новых координат aruco_map или привязки точки взлёта к карте.")
                if deferred:
                    # После взлёта один раз привязываем подтверждённые команды к позе на карте.
                    bound = self._validate_before_action(commands[index:], self._planning_snapshot("aruco_map"))
                    commands[index:] = bound["commands"]
                    approved[index:] = bound["preview"]
                command = commands[index]
                self._emit("step", mission_id=mission_id, step=index,
                           detail="Выполняется " + command["action"])
                self._step(command, approved[index:index + 1], mission["basis"].get("launch_pose"))
            self._check_cancel()
            status, detail = "completed", "Задание выполнено. Ожидание следующей команды."
        except Cancelled as exc:
            status, detail = "cancelled", str(exc)
        except Exception as exc:
            status, detail = "failed", str(exc) or type(exc).__name__
            self.error = detail
            LOG.exception("Ошибка задания %s на шаге %s", mission_id, self.current_step)
        finally:
            with self.lock:
                try:
                    if status == "completed" and self.cancel.is_set():
                        status, detail = "cancelled", self.stop_reason or "Задание отменено."
                    self.journal.update(mission_id, status, detail, self.current_step)
                    self._emit(status, mission_id=mission_id, detail=detail, step=self.current_step)
                finally:
                    self.active_id = self.current_step = None
                    if not self._control_threads:
                        self.phase = None

    def _step(self, command, approved, launch_pose=None):
        """Смещение и поворот отсчитываются от фактического положения в начале шага."""
        self._check_cancel()
        snap = self._planning_snapshot(approved[0]["frame_id"])
        one = self._validate_before_action([command], snap)
        self._check_preview(one["preview"], approved)
        target = one["preview"][0]
        action = command["action"]
        speed = command.get("speed", self._limit("speed_default", 0.5))
        if action == "TAKEOFF":
            with self.lock:
                self._check_cancel()
                if not self._grounded(snap):
                    raise FlightError("Повторный взлёт запрещён до подтверждённой посадки.")
                # Проверяем перенос или разворот между предпросмотром и реальным стартом.
                actual = snap["launch_pose"]
                if not actual or not launch_pose:
                    raise PlanRejected("Нет исходной позы взлёта. Подготовьте новый план.")
                self._check_pose(actual, launch_pose)
                self.home = dict(actual)
                self.start_id = self.active_id
                self._aruco_home = None
                self.journal.set_meta("home", self.home)
                self.phase = "TAKING_OFF"
            self._motion(target, speed, takeoff_altitude=command["altitude"])
            with self.lock:
                self._check_cancel()
                self.adapter.reset_aruco()
                self.phase = None
        elif action in ("GOTO", "MOVE_BODY", "ROTATE", "RETURN_HOME"):
            self._motion(target, speed)
        elif action == "WAIT":
            deadline = self.clock() + command["duration"]
            while self.clock() < deadline:
                self._check_cancel()
                if self._grounded(self._raw_snapshot()):
                    raise FlightError("Полёт завершился во время ожидания.")
                self.sleep(min(0.1, max(0, deadline - self.clock())))
            self._wait(self._airborne, count=1)
        elif action == "LAND":
            with self.command_lock:
                self._check_cancel()
                self.phase = "LANDING"
                self.safety_action = "LAND"
                if self.adapter.land() is False:
                    raise FlightError("Сервис land отклонил посадку.")
            self._wait(self._grounded, landing=True)
            self.phase = None
        elif action == "LED_CONTROL":
            self._check_cancel()
            try:
                if self.adapter.led(command["rgb"]) is False:
                    raise FlightError("Сервис подсветки отклонил команду.")
            except Exception as exc:
                self._check_cancel()
                raise FlightError("DC-LED-001: Не удалось выполнить команду подсветки. "
                                  "Связь с исполнителем остаётся доступна.") from exc
        elif action == "CAMERA_SHOT":
            self._check_cancel()
            try:
                path = self.adapter.camera()
            except Exception as exc:
                self._check_cancel()
                raise FlightError("DC-CAM-001: Не удалось сделать снимок. "
                                  "Связь с исполнителем остаётся доступна.") from exc
            self._emit("step", mission_id=self.active_id, step=self.current_step,
                       detail="Снимок сохранён: " + str(path))
        else:
            raise FlightError("Неизвестное действие: " + str(action))

    def _check_generation(self, generation):
        if generation != self.control_generation:
            raise ControlSuperseded("Действие заменено новой командой управления.")

    def _wait(self, predicate, timeout=None, *, landing=False, generation=None, count=3,
              frame_id="map", timeout_detail=None):
        """Считает только разные сообщения, полученные после запроса к сервису.

        Положение поступает из одного потока, приземление и остановка моторов
        подтверждаются двумя отдельными потоками MAVROS. Чтение кэша не является
        измерением. Тайм-аут операции отсчитывается после ответа сервиса.
        """
        if timeout is None:
            timeout = self._limit("operation_timeout", 60.0)
        deadline = self.clock() + timeout
        keys = ("state_seq", "extended_seq") if landing else ("sample_seq",)

        def counters(snap):
            return tuple(snap.get(k) for k in keys)

        previous = counters(self._raw_snapshot(frame_id))
        consecutive = 0
        while self.clock() < deadline:
            if generation is None:
                self._check_cancel()
            else:
                self._check_generation(generation)
                if self.shutdown_event.is_set():
                    raise Cancelled("Исполнитель завершает работу.")
            snap = self._raw_snapshot(frame_id)
            current = counters(snap)
            if all(type(value) is int and value > 0 and (old is None or value > old)
                   for value, old in zip(current, previous)):
                previous = current
                consecutive = consecutive + 1 if predicate(snap) else 0
                if consecutive >= count:
                    if landing:
                        # Одиночное сообщение «на земле» не сбрасывает привязку в полёте.
                        with self.lock:
                            self.home = self._aruco_home = None
                    return snap
            self.sleep(0.1)
        raise FlightError(timeout_detail or "Не получено подтверждение завершения действия за отведённое время.")

    def _reached(self, target, snap):
        return (snap["frame_id"] == target["frame_id"] and self._airborne(snap) and self._has_position(snap)
                and math.dist([snap[k] for k in ("x", "y", "z")],
                              [target[k] for k in ("x", "y", "z")]) <= self._limit("position_tolerance", 0.2)
                and angle_error(snap["yaw"], target["yaw"]) <= math.radians(self._limit("yaw_tolerance_deg", 5.0)))

    def _motion(self, target, speed, *, takeoff_altitude=None):
        """Взлёт задаём относительно корпуса, а фактический подъём измеряем в map."""
        takeoff = takeoff_altitude is not None
        feedback_frame = "map" if takeoff else "aruco_map"
        with self.command_lock:
            self._check_cancel()
            if target["frame_id"] != feedback_frame:
                raise PlanRejected("Цель задана в другой системе координат.")
            live = self._raw_snapshot(feedback_frame)
            if not takeoff and (not self._airborne(live) or not self._has_position(live)):
                raise TelemetryUnavailable("Нет положения в aruco_map для манёвра.")
            if live["home"] is None or target.get("xy_frame") != "takeoff":
                raise TelemetryUnavailable("Нет привязки цели к точке взлёта.")
            # Сервис ROS и подтверждение прибытия работают в исходных координатах.
            target = to_ros_pose(target, live["home"])
            if not all(math.isfinite(target[k]) for k in ("x", "y", "z", "yaw")):
                raise PlanRejected("Не удалось перевести цель в координаты ROS.")
            try:
                if takeoff:
                    # В body нулевые X, Y и yaw сохраняют позицию по горизонтали и курс.
                    result = self.adapter.navigate(0.0, 0.0, takeoff_altitude, 0.0, speed,
                                                   auto_arm=True, frame_id="body")
                else:
                    result = self.adapter.navigate(target["x"], target["y"], target["z"],
                                                   target["yaw"], speed, auto_arm=False, frame_id="aruco_map")
            except Exception:
                self._check_cancel()
                raise
            if result is False:
                raise FlightError("Сервис navigate отклонил команду.")
        self._check_cancel()
        self._wait(lambda snap: self._reached(target, snap), frame_id=feedback_frame)

    def _claim_control(self, control_id):
        """Повторно доставленную команду подтверждает из журнала без обращения к ROS."""
        if not control_id or self.journal.claim_control(control_id):
            return True
        previous = self.journal.control(control_id)
        if previous["status"] != "running":
            self._emit("control_completed" if previous["status"] == "completed" else "control_failed",
                       control_id=control_id, detail=previous["detail"])
        return False

    def request_control(self, action, control_id=None, expected_recovery_epoch=None):
        """Останавливает сценарий и передаёт ручное действие отдельному потоку."""
        if action == "RECOVER":
            return self._request_recovery(control_id, expected_recovery_epoch)
        if action not in ("HOLD", "LAND"):
            raise FlightError("Неизвестная управляющая команда.")
        with self.lock:
            if not self._claim_control(control_id):
                return False
            self.cancel.set()
            self.control_generation += 1
            if (action == "HOLD" and self.safety_action == "LAND"
                    and (self.phase == "LANDING" or self._control_threads)):
                action = "LAND"
            self.safety_action = action
            self.control_worker = threading.Thread(target=self._control,
                args=(action, control_id, self.control_generation), daemon=True)
            self._control_threads.add(self.control_worker)
            try:
                self.control_worker.start()
            except Exception:
                self._control_threads.discard(self.control_worker)
                if control_id:
                    self.journal.finish_control(control_id, "failed", "Не удалось запустить поток управления.")
                raise
            return True

    def _control(self, action, control_id, generation):
        """Приоритетная команда ждёт только освобождения сервиса движения."""
        success, detail = False, "Команда не завершена."
        try:
            with self.command_lock:
                self._check_generation(generation)
                snap = self._raw_snapshot()
                if action == "LAND":
                    self.phase = "LANDING"
                    if not self._grounded(snap) and self.adapter.land() is False:
                        raise FlightError("Сервис land отклонил посадку.")
                elif not self._grounded(snap):
                    # Для ручного удержания до распознавания карты доступна местная поза.
                    if snap["frame_id"] == "aruco_map" and not self._has_position(snap):
                        snap = self._raw_snapshot("map")
                    if not self._has_position(snap) or snap.get("armed") is not True:
                        raise TelemetryUnavailable("Неизвестно положение для удержания.")
                    if self.adapter.hold(snap) is False:
                        raise FlightError("Сервис удержания отклонил команду.")
            if action == "LAND" or self._grounded(snap):
                self._wait(self._grounded, landing=True, generation=generation)
                detail = "Подтверждены посадка и выключение моторов."
            else:
                self._wait(lambda s: self._reached(snap, s), generation=generation, frame_id=snap["frame_id"])
                detail = "Удержание подтверждено."
            self._check_generation(generation)
            success = True
        except Exception as exc:
            detail = str(exc)
            with self.lock:
                if not isinstance(exc, ControlSuperseded):
                    self.error = detail
                    self._reset_recovery_block_reason = detail
            LOG.warning("Команда %s не подтверждена: %s", action, detail)
        finally:
            with self.lock:
                self._control_threads.discard(threading.current_thread())
                if generation == self.control_generation:
                    self.phase = None
                elif success:
                    success, detail = False, "Команда заменена более новой."
                if control_id:
                    self.journal.finish_control(control_id, "completed" if success else "failed", detail)
                    self._emit("control_completed" if success else "control_failed",
                               control_id=control_id, detail=detail)

    def _late_motion(self):
        """Поздний ответ сервиса не считается успешным завершением прерванного задания."""
        with self.lock:
            if self.shutdown_event.is_set():
                return
            self._mark_uncertain()
            LOG.error("Поздний ответ ROS, повторяется %s. %s", self.safety_action, self.latched_error)
            self.request_control(self.safety_action)

    def _interrupt(self, reason, cause):
        self.stop_cause = cause
        self.stop_reason = self.error = reason
        self.cancel.set()
        for mission_id in self.reserved_generations:
            self.journal.update(mission_id, "failed", reason)
        self.reserved_generations.clear()
        if self.active_id and self.phase != "LANDING" and not self._control_threads:
            self.request_control("HOLD")

    def server_restarted(self):
        """Смена процесса сервера отзывает активные и уже полученные задания."""
        with self.lock:
            if self.active_id or self.reserved_generations:
                self._interrupt("Сервер перезапущен, задание отозвано.", "server_restart")

    def monitor(self):
        """Контролирует обмен с пультом и сброс Gazebo независимо от возраста координат."""
        with self.lock:
            now = self.clock()
            if (self.active_id and not self.link_interrupted
                    and now - self.last_link > self._limit("link_timeout", 3.0)):
                self.link_interrupted = True
                self._interrupt("Прервана связь с сервером.", "link_interrupted")
            if getattr(self.adapter, "_use_sim_time", False) is not True:
                return
            snap = self._raw_snapshot()
            ros_time = snap.get("ros_time")
            if type(ros_time) not in (int, float) or not math.isfinite(ros_time):
                return
            previous, self.last_ros_time = self.last_ros_time, ros_time
            if previous is not None and ros_time < previous - 0.001:
                self._gazebo_reset_seen = True
                self.recovery_epoch = str(uuid.uuid4())
                self._reset_recovery_window()
                self.latched_error = "Время Gazebo сброшено. Старое задание не продолжается."
                self._interrupt(self.latched_error, "gazebo_clock_reset")
                self.home = self._aruco_home = None
                self.start_id = self.recovery_epoch
                self.journal.set_meta("home", None)
                return
            if previous is None or ros_time > previous:
                self._observe_recovery(snap, now)
            if self._auto_recovery_pending() and self._recovery_reason(snap) is None:
                self._request_recovery("auto-gazebo-" + str(uuid.uuid4()), self.recovery_epoch, automatic=True)

    def _auto_recovery_pending(self):
        return (self.auto_recovery and self._gazebo_reset_seen
                and self._reset_recovery_block_reason is None
                and not getattr(self.adapter, "motion_uncertain", False))

    def _manual_recovery_guard(self, snap, command_lock_owned=False):
        """Принимает снимок и признак владения блокировкой. Возвращает причину запрета ручного
        восстановления или None.
        """
        if getattr(self.adapter, "_use_sim_time", False) is not True:
            return "Восстановление доступно только для симулятора Gazebo."
        if getattr(self.adapter, "motion_uncertain", False):
            check_land = getattr(self.adapter, "land_recovery_reason", None)
            if not callable(check_land) or not callable(getattr(self.adapter, "clear_settled_land", None)):
                return "Результат ROS-команды неизвестен; перезапустите исполнитель после проверки дрона."
            reason = check_land()
            if reason is not None:
                return reason
        if not command_lock_owned and self.command_lock.locked():
            return "Полётная команда ещё завершается; дождитесь её остановки."
        reason = self._ground_recovery_guard(snap)
        if reason:
            return reason
        if not (self.latched_error or self.error or self.stop_reason):
            return "Управление уже готово; восстановление не требуется."
        return None

    def _ground_recovery_guard(self, snap):
        """Проверяет по snap землю, моторы, завершение задач и вызовов ROS. Возвращает текст
        препятствия или None.
        """
        if self.shutdown_event.is_set():
            return "Исполнитель останавливается."
        if self.is_busy() or self.reserved_generations or (self.worker and self.worker.is_alive()):
            return "Дождитесь завершения остановки задания и управляющих команд."
        pending_motion = getattr(self.adapter, "pending_motion", None)
        try:
            motion_pending = pending_motion() if callable(pending_motion) else None
        except Exception:
            motion_pending = None
        if motion_pending is not False:
            return "Не подтверждено завершение всех полётных ROS-вызовов."
        if not (snap.get("armed") is False and snap.get("state_armed") is False
                and snap.get("telemetry_armed") is False and snap.get("landed") is True):
            return "Восстановление возможно только на земле с выключенными моторами."
        if snap.get("state_connected") is not True or snap.get("telemetry_connected") is not True:
            return "Оба источника должны подтвердить связь с автопилотом."
        ros_time = snap.get("ros_time")
        if (isinstance(ros_time, bool) or not isinstance(ros_time, (int, float))
                or not math.isfinite(ros_time)):
            return "Часы симулятора недостоверны."
        return None

    def _reset_recovery_window(self):
        self._recovery_since = self._recovery_seq = self._recovery_observed_at = None
        self._recovery_samples = 0

    def _observe_recovery(self, snap, now):
        """Отдельные измерения на земле после перезапуска симулятора."""
        seq = snap.get("sample_seq")
        if self._manual_recovery_guard(snap) or type(seq) is not int:
            self._reset_recovery_window()
            return
        if self._recovery_seq == seq:
            return
        if (self._recovery_seq is not None and
                (seq < self._recovery_seq or now - self._recovery_observed_at > 1)):
            self._reset_recovery_window()
        if self._recovery_since is None:
            self._recovery_since = now
        self._recovery_samples += 1
        self._recovery_seq, self._recovery_observed_at = seq, now

    def _recovery_reason(self, snap, command_lock_owned=False):
        reason = self._manual_recovery_guard(snap, command_lock_owned)
        if reason:
            return reason
        now = self.clock()
        if (self._recovery_samples < 3 or now - self._recovery_since < 2
                or now - self._recovery_observed_at > 1):
            return "Дождитесь двух секунд подтверждённого состояния на земле при работающих часах Gazebo."
        return None

    def _request_recovery(self, control_id, expected_recovery_epoch, *, automatic=False):
        """Сбрасывает состояние Gazebo на земле. Старые миссии не возобновляет."""
        with self.lock:
            if not control_id:
                raise FlightError("Для восстановления нужен идентификатор управляющей команды.")
            if not self._claim_control(control_id):
                return False
            acquired = self.command_lock.acquire(False)
            success = False
            try:
                if expected_recovery_epoch != self.recovery_epoch:
                    raise FlightError("Состояние восстановления изменилось.")
                if not acquired:
                    raise FlightError("Полётная команда ещё завершается.")
                snap = self._raw_snapshot()
                reason = self._recovery_reason(snap, command_lock_owned=True)
                if reason:
                    raise FlightError(reason)
                detail = "Управление восстановлено на земле. Подготовьте новый план."
                if getattr(self.adapter, "motion_uncertain", False):
                    if automatic:
                        raise FlightError("Для подтверждения посадки требуется ручное восстановление.")
                    self.adapter.clear_settled_land(lambda: self.journal.complete_recovery(control_id, detail))
                else:
                    self.journal.complete_recovery(control_id, detail)
                self.home = self._aruco_home = self.phase = self.current_step = None
                self.start_id = str(uuid.uuid4())
                self.cancel.set()
                self.control_generation += 1
                self.latched_error = self.error = self.stop_reason = self.stop_cause = None
                self._reset_recovery_block_reason = None
                self._gazebo_reset_seen = self.link_interrupted = False
                self.safety_action = "HOLD"
                self.recovery_epoch = str(uuid.uuid4())
                self._reset_recovery_window()
                success = True
            except Exception as exc:
                detail = str(exc)
                self.journal.finish_control(control_id, "failed", detail)
                if automatic:
                    self._reset_recovery_block_reason = detail
            finally:
                if acquired:
                    self.command_lock.release()
            if not automatic:
                self._emit("control_completed" if success else "control_failed", control_id=control_id, detail=detail)
            return success

    def shutdown(self):
        """Завершает потоки до закрытия бортового журнала."""
        with self.lock:
            self.shutdown_event.set()
            if self.active_id or self.reserved_generations:
                self._interrupt("Исполнитель завершает работу.", "shutdown")
            if hasattr(self.adapter, "on_late_motion"):
                self.adapter.on_late_motion = None
            workers = [self.worker, *self._control_threads]
        for worker in workers:
            if worker and worker.is_alive():
                worker.join()
