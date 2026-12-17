#!/usr/bin/env python3
"""Бортовой клиент Клевера и Gazebo. Обменивается заданиями и событиями через SSH-туннель."""

import argparse
import json
import logging
import os
import signal
import sys
import threading
import time
from contextlib import ExitStack
from pathlib import Path
from urllib import error, parse, request

from flight_executor import ExecutorJournal, FlightExecutor, FlightError


# Параметры передаются сервером через переменные окружения при запуске по SSH.
# Вручную их можно указать аргументами командной строки при запуске на борту.
def _arguments(argv):
    """Читает аргументы запуска или переменные окружения. Возвращает проверенные настройки соединения."""
    parser = argparse.ArgumentParser(description="Постоянный исполнитель Clover/Gazebo")
    # URL входа в туннель на самом борту. Адрес ноутбука в локальной сети здесь не нужен.
    parser.add_argument("--server", default=os.environ.get("DRONE_SERVER_URL"))
    # Секрет связи с пультом. Пароль пользователя SSH в нём не хранится.
    parser.add_argument("--token", default=os.environ.get("DRONE_EXECUTOR_TOKEN"),
                        help="Пульт задаёт DRONE_EXECUTOR_TOKEN при запуске через SSH")
    # Путь для журналов и фотографий можно выбрать отдельно от каталога программы.
    parser.add_argument("--data-dir", default=os.environ.get("DRONE_EXECUTOR_DATA_DIR",
                        str(Path.home() / ".local/share/drone-executor")))
    # Сервер физического дрона передаёт real, для симулятора предусмотрен gazebo.
    parser.add_argument("--mode", choices=("gazebo", "real"),
                        default=os.environ.get("DRONE_EXECUTOR_MODE", "gazebo"),
                        help="gazebo — симулятор, real — реальный Clover")
    args = parser.parse_args(argv)
    if args.mode not in ("gazebo", "real"):
        parser.error("DRONE_EXECUTOR_MODE должен быть gazebo или real.")
    if not args.server or not args.token:
        parser.error("Задайте DRONE_SERVER_URL и DRONE_EXECUTOR_TOKEN (или --server и --token).")
    return args


LOG = logging.getLogger("drone.executor")


def configure_console_encoding():
    """Перенастраивает доступные потоки вывода на UTF-8. Аргументов нет, результат — None."""
    for stream in (sys.stdout, sys.stderr):
        if stream is not None and hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="backslashreplace")


def configure_executor_logging(data_dir):
    """Размещает журнал executor.log в каталоге data_dir и настраивает вывод после запуска ROS.
    Возвращает None.
    """
    configure_console_encoding()
    for handler in list(LOG.handlers):
        LOG.removeHandler(handler)
        handler.close()
    LOG.disabled = False
    LOG.setLevel(logging.INFO)
    LOG.propagate = False
    formatter = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    handlers = [logging.FileHandler(Path(data_dir) / "executor.log", encoding="utf-8")]
    if sys.stderr is not None:
        handlers.append(logging.StreamHandler(sys.stderr))
    for handler in handlers:
        handler.setFormatter(formatter)
        LOG.addHandler(handler)


class ServerError(RuntimeError):
    """Ошибка HTTP с сохранённым кодом ответа сервера."""
    def __init__(self, code, detail, reason=None):
        """Принимает код HTTP и пояснение сервера и создаёт исключение с этими данными."""
        self.code = code
        self.reason = reason
        super().__init__(detail)


class HTTPTransport:
    """Отправляет сообщения с борта через канал, открытый сервером ноутбука."""
    def __init__(self, server, token, timeout=0.7):
        """Принимает адрес, ключ связи и время ожидания HTTP в секундах. Сохраняет параметры канала в
        объекте.
        """
        parsed = parse.urlsplit(server)
        if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.query:
            raise ValueError("Укажите URL без пароля и параметров. Для туннеля используется http://127.0.0.1:18080.")
        self.server, self.token, self.timeout = server.rstrip("/"), token, timeout
        # Связь через туннель идёт напрямую, без системного HTTP-прокси.
        self.opener = request.build_opener(request.ProxyHandler({}))

    def post(self, path, body):
        """Преобразует словарь body в JSON, отправляет по маршруту path и возвращает расшифрованный
        ответ.
        """
        payload = json.dumps(body, ensure_ascii=False, allow_nan=False).encode("utf-8")
        return self._post_payload(path, payload, {"Content-Type": "application/json"})

    def post_photo(self, photo_id, data, executor_id, name, captured_at):
        """Принимает идентификаторы, байты PNG, имя и время съёмки в секундах Unix. Возвращает
        подтверждение сервера.
        """
        return self._post_payload("/executor/photos/" + photo_id, data, {
            "Content-Type": "image/png", "X-Executor-Id": executor_id,
            "X-Photo-Name": name, "X-Captured-At": repr(captured_at)})

    def _post_payload(self, path, payload, headers):
        """Добавляет авторизацию к заголовкам, передаёт байты по маршруту path и возвращает ответ JSON.
        При отказе вызывает ServerError.
        """
        headers = dict(headers, Authorization="Bearer " + self.token)
        req = request.Request(self.server + path, data=payload, method="POST",
                              headers=headers)
        try:
            # Тайм-аут сокета в секундах. Для снимков используется отдельный канал с увеличенным
            # тайм-аутом.
            with self.opener.open(req, timeout=self.timeout) as response:
                # Предельный размер читаемого ответа, 2 МиБ.
                data = response.read(2 * 1024 * 1024)
                return json.loads(data.decode("utf-8"))
        except error.HTTPError as exc:
            detail = exc.read(16384).decode("utf-8", errors="replace")
            try:
                description = json.loads(detail).get("detail")
                if isinstance(description, str):
                    detail = description
            except (ValueError, AttributeError):
                pass
            reason = exc.headers.get("X-Drone-Error-Code") if exc.headers else None
            raise ServerError(exc.code, "HTTP {}: {}".format(exc.code, detail), reason) from exc


class ExecutorClient:
    """Объединяет исполнитель, сетевой обмен, контроль состояния и необязательную передачу снимков."""
    def __init__(self, runner, transport, photo_uploader=None, mode="gazebo"):
        """Принимает исполнитель, канал, загрузчик фото и режим. Создаёт объекты синхронизации,
        сохраняя события через журнал.
        """
        if mode not in ("gazebo", "real"):
            raise ValueError("Режим исполнителя должен быть gazebo или real.")
        self.runner, self.transport = runner, transport
        self.mode = mode
        self.mode_verified = mode == "gazebo"
        self.photo_uploader = photo_uploader
        # Сигнал общего завершения для всех фоновых потоков.
        self.stop = threading.Event()
        # epoch меняется при перезапуске сервера на ноутбуке.
        self.epoch = None
        self.epoch_lock = threading.Lock()
        self.connected = threading.Event()
        self.threads = []
        self.runner.event_sink = self.runner.journal.queue_event

    def identity(self):
        """Возвращает словарь с постоянным идентификатором борта и идентификатором текущего процесса."""
        return {"executor_id": self.runner.executor_id, "session_id": self.runner.session_id}

    def _post_event(self, event):
        # Длинный ответ ROS сохраняется в журнале целиком. В API поле detail ограничено 2000 знаками.
        if isinstance(event.get("detail"), str):
            event = dict(event, detail=event["detail"][:2000])
        acknowledgment = self.transport.post("/executor/events", event)
        if acknowledgment.get("ok") is not True:
            raise FlightError("Сервер не подтвердил запись события.")
        return acknowledgment

    def _epoch(self, value):
        """Получает идентификатор запуска сервера. При смене вызывает обработчик перезапуска,
        возвращает None.
        """
        if not value:
            raise FlightError("Ответ сервера не содержит идентификатор запуска.")
        with self.epoch_lock:
            if self.epoch is not None and value != self.epoch:
                self.runner.server_restarted()
            self.epoch = value

    def heartbeat_once(self):
        """Отправляет состояние борта и принимает прямые команды пульта."""
        payload = self.identity()
        telemetry = self.runner.snapshot()
        payload.update(mode=self.mode, telemetry=telemetry, limits=self.runner.limits.to_dict())
        sent_active_id = telemetry.get("active_mission_id")
        response = self.transport.post("/executor/heartbeat", payload)
        if self.stop.is_set():
            return
        expected = response.get("expected_executor_mode")
        self.mode_verified = (expected == self.mode and response.get("mode_compatible") is True
                              or expected is None and self.mode == "gazebo")
        if not self.mode_verified:
            raise FlightError("DC-ENV-003: Сервер не подтвердил выбранный режим исполнителя. "
                              "Новые задания не принимаются.")
        self._epoch(response.get("server_epoch"))
        self.runner.note_link()
        control = response.get("control")
        if control:
            if control["action"] == "RECOVER":
                self.runner.request_control("RECOVER", control["id"],
                    expected_recovery_epoch=control.get("target_recovery_epoch"))
            else:
                self.runner.request_control(control["action"], control["id"])
        # Учитываем только задание, которое уже шло при отправке этого отчёта.
        elif (sent_active_id and sent_active_id == self.runner.active_id
              and response.get("active_mission_id") != sent_active_id
              and not self.runner.cancel.is_set()):
            self.runner.request_control("HOLD")

    def _heartbeat_loop(self):
        """По таймеру вызывает обмен состоянием до сигнала остановки. Возвращает None после завершения
        цикла.
        """
        was_online = False
        next_warning = 0.0
        while not self.stop.is_set():
            started = time.monotonic()
            try:
                self.heartbeat_once()
                self.connected.set()
                if not was_online:
                    LOG.info("Связь с сервером установлена.")
                was_online = True
            except Exception as exc:
                self.connected.clear()
                if was_online or started >= next_warning:
                    LOG.warning("Нет связи с сервером: %s", exc)
                    # При длительной недоступности сервера повторяем предупреждение раз в 30 с.
                    next_warning = started + 30.0
                was_online = False
            # Цель — один обмен каждые 0,2 с, минимальная пауза между запросами 0,01 с.
            self.stop.wait(max(0.01, 0.2 - (time.monotonic() - started)))

    def flush_event(self):
        """Передаёт первое событие из журнала. Возвращает True для обработанной записи и False при
        пустой очереди.
        """
        next_item = self.runner.journal.next_event()
        if not next_item:
            return False
        event_id, event = next_item
        if event.get("session_id") != self.runner.session_id:
            self.runner.journal.finish_event(event_id)
            return True
        try:
            # POST /executor/events. Борт передаёт пульту событие из очереди.
            self._post_event(event)
        except ServerError as exc:
            # После разрыва канала сервер может ещё ждать регистрацию этого же сеанса.
            if exc.code == 409 and exc.reason == "DC-STATE-001":
                self.connected.clear()
                raise
            if exc.code not in (404, 409):
                raise
            LOG.warning("Сервер отклонил устаревшее событие: %s", exc)
        self.runner.journal.finish_event(event_id)
        return True

    def _dispatch_loop(self):
        """Обрабатывает накопленные события и запрашивает новые задания до закрытия клиента. Возвращает
        None.
        """
        last_error, last_warning = None, float("-inf")
        while not self.stop.is_set():
            try:
                # Сервер принимает события лишь после регистрации сеанса через heartbeat.
                if not self.connected.wait(0.2):
                    continue
                # За проход выгружаем до 20 событий, затем запрашиваем новое задание.
                for _ in range(20):
                    if self.stop.is_set() or not self.flush_event():
                        break
                if self.connected.is_set():
                    self.claim_once()
                last_error = None
            except Exception as exc:
                description, now = str(exc), time.monotonic()
                if description != last_error or now - last_warning >= 30.0:
                    LOG.warning("Обмен заданиями: %s", description)
                    last_error, last_warning = description, now
            # Пауза между обращениями за заданиями составляет 0,5 с.
            self.stop.wait(0.5)

    def claim_once(self):
        """Запрашивает задание при готовности борта. После подтверждения сервера передаёт задание
        исполнителю. Возвращает None.
        """
        if self.stop.is_set() or self.runner.is_busy() or self.epoch is None or not self.mode_verified:
            return
        # Телеметрия и отчёты передаются даже при заблокированном запуске. За новым заданием
        # обращаемся только в готовом состоянии.
        if self.runner.snapshot()["state"] not in ("GROUNDED", "AIRBORNE"):
            return
        # POST /executor/claim. Борт запрашивает подтверждённое задание в текущем сеансе.
        response = self.transport.post("/executor/claim", self.identity())
        claimed_epoch = response.get("server_epoch")
        # Смену сервера подтверждает только обмен телеметрией. Запоздалый ответ со старым
        # идентификатором отклоняется.
        with self.epoch_lock:
            if self.stop.is_set() or not claimed_epoch or claimed_epoch != self.epoch:
                return
        mission = response.get("mission")
        if not mission:
            return

        mission_id = mission["id"]
        if not self.runner.reserve(mission):
            row = self.runner.journal.get(mission_id)
            # При повторной доставке известного задания сообщаем результат из журнала. Повторный
            # запуск запрещён.
            event = row["status"] if row["status"] in ("completed", "failed", "cancelled") else "failed"
            payload = self.identity()
            payload.update(event=event, mission_id=mission_id,
                           detail=row.get("detail") or "Повторная доставка не выполняется.")
            self._post_event(payload)
            return
        accepted = self.identity()
        accepted.update(mission_id=mission_id, event="accepted")
        try:
            # POST /executor/events. До запуска пульт должен подтвердить получение статуса accepted.
            acknowledgment = self._post_event(accepted)
            with self.epoch_lock:
                if self.stop.is_set() or not self.mode_verified:
                    raise FlightError("Запуск отменён при остановке клиента или смене режима.")
                if acknowledgment.get("server_epoch") != claimed_epoch or self.epoch != claimed_epoch:
                    raise FlightError("Сервер перезапущен после получения задания. Подтверждение устарело.")
                self.runner.start_reserved(mission)
        except Exception as exc:
            self.runner.release_reservation(mission_id)
            detail = "Запуск не подтверждён. Повторного запуска не будет. " + str(exc)
            self.runner.journal.update(mission_id, "failed", detail)
            event = self.identity()
            event.update(event="failed", mission_id=mission_id, detail=detail)
            self.runner.journal.queue_event(event)
            raise

    def _watchdog_loop(self):
        """Ведёт наблюдение за соединением независимо от задержек HTTP."""
        while not self.stop.is_set():
            try:
                self.runner.monitor()
            except Exception:
                LOG.exception("Ошибка наблюдения за состоянием")
            self.stop.wait(0.1)

    def _photo_loop(self):
        """Передаёт снимки, когда пульт уже зарегистрировал идентификатор борта."""
        while not self.stop.is_set():
            # До первого heartbeat пульт может отклонить снимки из прежнего сеанса как чужие.
            if not self.connected.wait(0.2):
                continue
            try:
                self.photo_uploader.run(self.stop)
            except Exception:
                LOG.exception("Передача фотографий приостановлена. Полётный обмен продолжается.")
            # После сбоя загрузчика ждём 30 с, пока другие службы продолжают работу.
            self.stop.wait(30.0)

    def start(self):
        """Запускает по одному потоку для каждой службы."""
        if self.threads or self.stop.is_set():
            raise RuntimeError("Клиент уже запущен или остановлен.")
        functions = [self._heartbeat_loop, self._dispatch_loop, self._watchdog_loop]
        if self.photo_uploader is not None:
            functions.append(self._photo_loop)
        for function in functions:
            thread = threading.Thread(target=function, name=function.__name__, daemon=True)
            thread.start()
            self.threads.append(thread)

    def close(self):
        """Останавливает исполнителя до закрытия ROS и журнала."""
        with self.epoch_lock:
            if self.stop.is_set():
                return
            self.stop.set()
        try:
            self.runner.shutdown()
        finally:
            for thread in self.threads:
                thread.join(timeout=6 if thread.name == "_photo_loop" else 2)


def main(argv=None):
    """Запускает один экземпляр бортового клиента на каталог данных."""
    configure_console_encoding()
    args = _arguments(argv)
    import fcntl
    from ros_adapter import ROSAdapter

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    data_dir = Path(args.data_dir).expanduser()
    data_dir.mkdir(parents=True, exist_ok=True)
    transport = HTTPTransport(args.server, args.token)
    interrupted = threading.Event()

    # Пульт читает executor_id из журнала сразу после захвата блокировки, ещё до готовности ROS.
    with ExitStack() as stack:
        process_lock = stack.enter_context((data_dir / "executor.lock").open("a+"))
        try:
            fcntl.flock(process_lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("Исполнитель уже запущен для этой папки данных.") from None
        journal = ExecutorJournal(data_dir / "executor.sqlite3")
        stack.callback(journal.close)
        adapter = ROSAdapter(data_dir / "photos", require_sim_time=args.mode == "gazebo",
                             require_wall_time=args.mode == "real")
        stack.callback(adapter.close)
        configure_executor_logging(data_dir)
        runner = FlightExecutor(adapter, journal)

        # У передачи снимков свой поток и более долгий тайм-аут, чем у полётных сообщений.
        photo_uploader = None
        try:
            from photo_transfer import PhotoUploader
            photo_uploader = PhotoUploader(
                data_dir / "photos", data_dir / "photo_uploads.sqlite3",
                runner.executor_id, HTTPTransport(args.server, args.token, timeout=5.0))
        except Exception:
            LOG.exception("Передача фотографий недоступна. Снимки сохраняются на борту.")

        for sig in (signal.SIGTERM, signal.SIGINT):
            previous = signal.signal(sig, lambda *_: interrupted.set())
            stack.callback(signal.signal, sig, previous)
        client = ExecutorClient(runner, transport, photo_uploader, mode=args.mode)
        stack.callback(client.close)
        client.start()
        LOG.info("Исполнитель запущен. Режим %s, ID=%s", args.mode, runner.executor_id)
        while not interrupted.wait(0.2):
            if adapter.rospy.is_shutdown():
                break


if __name__ == "__main__":
    main()
