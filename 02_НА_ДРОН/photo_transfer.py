# =======================================================================================================
# PHOTO_TRANSFER.PY    •    ПЕРЕДАЧА СНИМКОВ НА НОУТБУК
# =======================================================================================================
#
# НАЗНАЧЕНИЕ ФАЙЛА
# Ищет завершённые изображения, отправляет их независимо от выполнения действий и сохраняет квитанции
# между запусками.
#
# ЗАВИСИМОСТИ
# Python 3.8+, SQLite, стандартные библиотеки. Сетевой клиент HTTPTransport передаётся при создании
# очереди.
#
# СВЯЗАННЫЕ ФАЙЛЫ
# ros_adapter.py сохраняет PNG, executor.py запускает очередь, server.py принимает файлы и обслуживает
# галерею.
#
# ОГЛАВЛЕНИЕ
# Порядок в файле учитывает зависимости. Для поиска по Ctrl+F введите «БЛОК» и код через пробел.
# Номера строк относятся к этой версии. После правок используйте также имена функций.
#
# P01   Импорт библиотек                                                  строки 35–55
# P02   Настройки хранения фотографий                                     строки 58–151
# P03   Поиск новых фотографий                                            строки 200–256
# P04   Подготовка изображения к передаче                                 строки 153–198
# P05   Передача на ноутбук                                               строки 258–277
# P06   Подтверждение получения                                           строки 279–296
# P07   Обработка ошибок передачи                                         строки 298–344
#
# =======================================================================================================

"""Передача завершённых снимков на ноутбук. Собственная очередь SQLite хранит результаты между
запусками.
"""

# БЛОК P01. ИМПОРТ БИБЛИОТЕК    |    строки 35–55
# ────────────────────────────────────────────────────────────────────────────────────────
# Назначение — Подключает средства работы с файлами, идентификаторами фото и журналом передачи.
# Вход и переменные — Модули Python для каталогов, SQLite, времени и обработки байтов
# Результат — Доступные операции чтения снимков и хранения квитанций
# Выполняется при загрузке модуля Python.
# Работает с локальными данными и библиотеками этого блока.
# Связанные участки кода
#   photo_transfer.py | P02 | строки 58–151    •    photo_transfer.py | P03 | строки 200–256
#   photo_transfer.py | P04 | строки 153–198
# ────────────────────────────────────────────────────────────────────────────────────────
import hashlib
import logging
import math
import os
import re
import sqlite3
import stat
import time
from datetime import datetime
from pathlib import Path


# БЛОК P02. НАСТРОЙКИ ХРАНЕНИЯ ФОТОГРАФИЙ    |    строки 58–151
# ────────────────────────────────────────────────────────────────────────────────────────
# Назначение — Определяет правила именования и размера PNG, создаёт очередь и хранит квитанции отправки.
# Вход и переменные — photo_dir, db_path, executor_id, transport, clock, MAX_PHOTO_BYTES в байтах и
#                     RETRY_SECONDS в секундах
# Результат — Объект PhotoUploader с каталогом снимков и журналом SQLite
# Вызывают из других блоков — main() [E12], PhotoUploader.run_once() [P03], PhotoUploader.run_once()
#                             [P05], PhotoUploader.run_once() [P06], PhotoUploader.run_once() [P07]
# Работает с локальными данными и библиотеками этого блока.
# Связанные участки кода
#   executor.py | E12 | строки 565–678    •    ros_adapter.py | R14 | строки 933–970
#   photo_transfer.py | P03 | строки 200–256    •    photo_transfer.py | P04 | строки 153–198
#   photo_transfer.py | P06 | строки 279–296    •    photo_transfer.py | P07 | строки 298–344
# ────────────────────────────────────────────────────────────────────────────────────────
LOG = logging.getLogger("drone.executor")
# Максимальный размер одного снимка в байтах. Согласован с приёмником на сервере, 8 МиБ.
MAX_PHOTO_BYTES = 8 * 1024 * 1024
# Пауза в секундах до повторной попытки передачи при временной ошибке.
RETRY_SECONDS = 30.0
# Формат имени с датой и временем UTC, микросекундами и случайным суффиксом.
PHOTO_NAME = re.compile(r"shot_(\d{8}T\d{6}_\d{6})_[0-9a-f]{8}\.png\Z", re.ASCII)
# Первые восемь байтов формата PNG.
PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"


class RejectedPhoto(ValueError):
    """Постоянная ошибка файла, повтор возможен только после его изменения."""


class _ClosingDatabase:
    """Добавляет явное закрытие соединения к стандартному управлению транзакцией SQLite."""
    def __init__(self, connection):
        """Сохраняет переданное соединение SQLite на время работы блока with."""
        self.connection = connection

    def __enter__(self):
        """Выдаёт сохранённое соединение SQLite вызывающему блоку with."""
        return self.connection

    def __exit__(self, exc_type, exc, traceback):
        """Принимает сведения об исключении, завершает транзакцию и закрывает базу. Возвращает None и
        не подавляет ошибки.
        """
        try:
            self.connection.__exit__(exc_type, exc, traceback)
        finally:
            self.connection.close()


class PhotoUploader:
    """Независимая очередь доставки PNG. Сбой передачи не останавливает выполнение задания."""
    def __init__(self, photo_dir, db_path, executor_id, transport, clock=time.time):
        """Принимает папку фото, путь к базе, идентификатор исполнителя, транспорт и часы Unix. Создаёт
        таблицы квитанций и повторов.
        """
        self.photo_dir, self.db_path = Path(photo_dir), Path(db_path)
        self.executor_id, self.transport, self.clock = executor_id, transport, clock
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        # Вызов → photo_transfer.py | P02 | PhotoUploader._database() | строки 124–133
        with self._database() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS uploads(
                name TEXT PRIMARY KEY, size INTEGER NOT NULL, mtime_ns INTEGER NOT NULL,
                photo_id TEXT, status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt REAL NOT NULL DEFAULT 0, detail TEXT)""")
            db.execute("CREATE TABLE IF NOT EXISTS retry_gate(id INTEGER PRIMARY KEY, next_attempt REAL NOT NULL)")

    def _database(self):
        # Короткое соединение на одну операцию отделяет журнал загрузки от полётного журнала. Ожидание
        # блокировки — до 1 с.
        """Открывает базу этого загрузчика и возвращает объект, который закроет соединение после
        операции.
        """
        db = sqlite3.connect(str(self.db_path), timeout=1.0)
        db.row_factory = sqlite3.Row
        # Вызов → photo_transfer.py | P02 | _ClosingDatabase.__init__() | строки 89–91
        return _ClosingDatabase(db)

    def receipt(self, name):
        """По имени файла возвращает последнюю квитанцию словарём или None при отсутствии записи."""
        # Вызов → photo_transfer.py | P02 | PhotoUploader._database() | строки 124–133
        with self._database() as db:
            row = db.execute("SELECT * FROM uploads WHERE name=?", (name,)).fetchone()
            return dict(row) if row else None

    def _record(self, name, info, photo_id, status, attempts, next_attempt=0.0, detail=None):
        """Сохраняет метаданные файла, результат, номер попытки и время следующей отправки в секундах
        Unix. Возвращает None.
        """
        # Вызов → photo_transfer.py | P02 | PhotoUploader._database() | строки 124–133
        with self._database() as db:
            db.execute("""INSERT OR REPLACE INTO uploads
                (name,size,mtime_ns,photo_id,status,attempts,next_attempt,detail)
                VALUES(?,?,?,?,?,?,?,?)""", (name, info.st_size, info.st_mtime_ns,
                    photo_id, status, attempts, next_attempt, detail))

    # БЛОК P04. ПОДГОТОВКА ИЗОБРАЖЕНИЯ К ПЕРЕДАЧЕ    |    строки 153–198
    # ────────────────────────────────────────────────────────────────────────────────────────
    # Назначение — Проверяет тип, размер, неизменность файла и сигнатуру PNG при чтении.
    # Вход и переменные — Путь path, ожидаемые сведения expected и предел размера в байтах
    # Результат — Данные PNG для формирования идентификатора и отправки либо ошибка RejectedPhoto
    # Вызывают из других блоков — PhotoUploader.run_once() [P03]
    # Работает с локальными данными и библиотеками этого блока.
    # Связанные участки кода
    #   photo_transfer.py | P02 | строки 58–151    •    photo_transfer.py | P03 | строки 200–256
    #   photo_transfer.py | P05 | строки 258–277    •    photo_transfer.py | P07 | строки 298–344
    # ────────────────────────────────────────────────────────────────────────────────────────
    @staticmethod
    def _read(path, expected):
        """Проверяет путь и ожидаемые метаданные. Возвращает байты неизменившегося PNG либо вызывает
        исключение.
        """
        match = PHOTO_NAME.fullmatch(path.name)
        if not match:
            raise RejectedPhoto("Некорректное имя снимка")
        try:
            datetime.strptime(match.group(1), "%Y%m%dT%H%M%S_%f")
        except ValueError as exc:
            raise RejectedPhoto("Некорректное время в имени снимка") from exc
        if not math.isfinite(expected.st_mtime):
            raise RejectedPhoto("Некорректное время снимка")
        if not 0 < expected.st_size <= MAX_PHOTO_BYTES:
            raise RejectedPhoto("Размер снимка должен быть не более 8 МиБ")
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
        descriptor = os.open(str(path), flags)
        with os.fdopen(descriptor, "rb") as source:
            opened = os.fstat(source.fileno())
            if (not stat.S_ISREG(opened.st_mode) or path.is_symlink()
                    or (opened.st_dev, opened.st_ino) != (expected.st_dev, expected.st_ino)
                    or (opened.st_size, opened.st_mtime_ns) != (expected.st_size, expected.st_mtime_ns)):
                raise OSError("Снимок изменился до чтения")
            data = source.read(MAX_PHOTO_BYTES + 1)
            after = os.fstat(source.fileno())
            if (after.st_size, after.st_mtime_ns) != (opened.st_size, opened.st_mtime_ns):
                raise OSError("Снимок изменился во время чтения")
        if len(data) > MAX_PHOTO_BYTES:
            raise RejectedPhoto("Снимок превышает 8 МиБ")
        if len(data) != expected.st_size:
            raise OSError("Снимок прочитан не полностью")
        if not data.startswith(PNG_SIGNATURE):
            raise RejectedPhoto("Файл не является PNG")
        return data

    # БЛОК P03. ПОИСК НОВЫХ ФОТОГРАФИЙ    |    строки 200–256
    # ────────────────────────────────────────────────────────────────────────────────────────
    # Назначение — Ищет в каталоге снимки по маске shot_*.png, исключает ссылки и учитывает квитанции и время
    #              следующей попытки.
    # Вход и переменные — photo_dir, записи receipt и текущее время clock в секундах
    # Результат — Снимок и сведения о файле для чтения либо завершение прохода по каталогу
    # Вызывают из других блоков — PhotoUploader.run() [P07]
    # Вызовы других блоков — PhotoUploader._database() [P02], PhotoUploader.receipt() [P02],
    #                        PhotoUploader._read() [P04]
    # Связанные участки кода
    #   executor.py | E11 | строки 540–563    •    ros_adapter.py | R14 | строки 933–970
    #   photo_transfer.py | P02 | строки 58–151    •    photo_transfer.py | P04 | строки 153–198
    #   photo_transfer.py | P07 | строки 298–344
    # ────────────────────────────────────────────────────────────────────────────────────────
    def run_once(self):
        """Выбирает первый доступный снимок из папки. Возвращает True после попытки обработки, False
        при отсутствии готовых файлов.
        """
        # Вызов → photo_transfer.py | P02 | PhotoUploader._database() | строки 124–133
        with self._database() as db:
            gate = db.execute("SELECT next_attempt FROM retry_gate WHERE id=1").fetchone()
        if gate and gate[0] > self.clock():
            return False
        if not self.photo_dir.exists() or self.photo_dir.is_symlink():
            return False
        with os.scandir(str(self.photo_dir)) as entries:
            candidates = sorted(entry.name for entry in entries
                if entry.name.startswith("shot_") and entry.name.endswith(".png")
                and entry.is_file(follow_symlinks=False))
        for name in candidates:
            path = self.photo_dir / name
            try:
                info = path.lstat()
            except OSError:
                continue
            if not stat.S_ISREG(info.st_mode):
                continue
            # Вызов → photo_transfer.py | P02 | PhotoUploader.receipt() | строки 135–140
            previous = self.receipt(name)
            # Размер в байтах и время изменения в наносекундах отличают новый файл от уже
            # обработанного.
            same = previous and (previous["size"], previous["mtime_ns"]) == (info.st_size, info.st_mtime_ns)
            now = self.clock()
            if same and (previous["status"] in ("uploaded", "rejected")
                         or previous["next_attempt"] > now):
                continue
            attempts = (previous["attempts"] if same else 0) + 1
            photo_id = None
            sending = False
            try:
                # Вызов → photo_transfer.py | P04 | PhotoUploader._read() | строки 165–198
                data = self._read(path, info)
                # Сумма имени и данных различает снимки и предотвращает дублирование при повторной
                # отправке.
                photo_id = hashlib.sha256(name.encode("ascii") + b"\0" + data).hexdigest()
                # Время следующей попытки записывается до запроса. При потере ответа следующий проход
                # сохранит тот же идентификатор.

                # БЛОК P05. ПЕРЕДАЧА НА НОУТБУК    |    строки 258–277
                # ────────────────────────────────────────────────────────────────────────────────────────
                # Назначение — Борт отправляет снимок на пульт по POST /executor/photos/{photo_id} и сохраняет состояние
                #              отправки.
                # Вход и переменные — photo_id, data, executor_id, имя файла и время изменения в секундах
                # Результат — Ответ пульта для проверки квитанции или исключение передачи
                # Часть функции → photo_transfer.py | P03 | PhotoUploader.run_once() | строки 214–331
                # Переход из предыдущей части общей функции по условию ветки.
                # Вызовы других блоков — HTTPTransport.post_photo() [E04], PhotoUploader._record() [P02]
                # Связанные участки кода
                #   executor.py | E04 | строки 144–220    •    executor.py | E11 | строки 540–563
                #   photo_transfer.py | P04 | строки 153–198    •    photo_transfer.py | P06 | строки 279–296
                #   photo_transfer.py | P07 | строки 298–344    •    server.py | S18 | строки 2422–2730
                # ────────────────────────────────────────────────────────────────────────────────────────
                # Вызов → photo_transfer.py | P02 | PhotoUploader._record() | строки 142–151
                self._record(name, info, photo_id, "pending", attempts, now + RETRY_SECONDS)
                sending = True
                # POST /executor/photos/{photo_id}. Борт передаёт пульту байты и метаданные PNG.
                # Вызов → executor.py | E04 | HTTPTransport.post_photo() | строки 187–195
                result = self.transport.post_photo(photo_id, data, self.executor_id, name, info.st_mtime)

                # БЛОК P06. ПОДТВЕРЖДЕНИЕ ПОЛУЧЕНИЯ    |    строки 279–296
                # ────────────────────────────────────────────────────────────────────────────────────────
                # Назначение — Сверяет признак успеха и идентификатор снимка в ответе пульта.
                # Вход и переменные — Ответ result, ожидаемый photo_id и запись о снимке
                # Результат — Состояние uploaded в журнале после подтверждения получения
                # Часть функции → photo_transfer.py | P03 | PhotoUploader.run_once() | строки 214–331
                # Переход из предыдущей части общей функции по условию ветки.
                # Вызовы других блоков — PhotoUploader._record() [P02]
                # Связанные участки кода
                #   photo_transfer.py | P02 | строки 58–151    •    photo_transfer.py | P03 | строки 200–256
                #   photo_transfer.py | P05 | строки 258–277    •    photo_transfer.py | P07 | строки 298–344
                #   server.py | S18 | строки 2422–2730
                # ────────────────────────────────────────────────────────────────────────────────────────
                # Сервер подтверждает и успех, и точный идентификатор сохранённой фотографии.
                if not isinstance(result, dict) or result.get("ok") is not True or result.get("id") != photo_id:
                    raise ValueError("Сервер не подтвердил идентификатор снимка")
                # Вызов → photo_transfer.py | P02 | PhotoUploader._record() | строки 142–151
                self._record(name, info, photo_id, "uploaded", attempts)

            # БЛОК P07. ОБРАБОТКА ОШИБОК ПЕРЕДАЧИ    |    строки 298–344
            # ────────────────────────────────────────────────────────────────────────────────────────
            # Назначение — Разделяет окончательные отказы и временные ошибки и продолжает фоновую работу до
            #              остановки.
            # Вход и переменные — Исключение чтения или отправки, код HTTP, RETRY_SECONDS в секундах и stop_event
            # Результат — Отметка об отклонении или время следующей попытки для повторной отправки
            # Часть функции → photo_transfer.py | P03 | PhotoUploader.run_once() | строки 214–331
            # Вызывают из других блоков — ExecutorClient._photo_loop() [E11]
            # Вызовы других блоков — PhotoUploader._database() [P02], PhotoUploader._record() [P02],
            #                        PhotoUploader.run_once() [P03]
            # Связанные участки кода
            #   executor.py | E11 | строки 540–563    •    photo_transfer.py | P02 | строки 58–151
            #   photo_transfer.py | P03 | строки 200–256    •    photo_transfer.py | P04 | строки 153–198
            #   photo_transfer.py | P05 | строки 258–277    •    photo_transfer.py | P06 | строки 279–296
            # ────────────────────────────────────────────────────────────────────────────────────────
            except RejectedPhoto as exc:
                # Вызов → photo_transfer.py | P02 | PhotoUploader._record() | строки 142–151
                self._record(name, info, photo_id, "rejected", attempts, detail=str(exc))
                LOG.warning("Фотография оставлена в Ubuntu: %s: %s", name, exc)
            except Exception as exc:
                # Отказы из-за конфликта, размера или формата окончательны. Сетевые ошибки допускают
                # повтор.
                rejected = getattr(exc, "code", None) in (409, 413, 422)
                # Вызов → photo_transfer.py | P02 | PhotoUploader._record() | строки 142–151
                self._record(name, info, photo_id, "rejected" if rejected else "pending", attempts,
                             0.0 if rejected else self.clock() + RETRY_SECONDS, str(exc))
                if sending and not rejected:
                    # Вызов → photo_transfer.py | P02 | PhotoUploader._database() | строки 124–133
                    with self._database() as db:
                        db.execute("INSERT OR REPLACE INTO retry_gate(id,next_attempt) VALUES(1,?)",
                                   (self.clock() + RETRY_SECONDS,))
                LOG.warning("Фотография %s: %s; оригинал сохранён в Ubuntu", name, exc)
            return True
        return False

    def run(self, stop_event):
        """Обрабатывает очередь до установки события stop_event. После завершения возвращает None."""
        while not stop_event.is_set():
            try:
                # Вызов → photo_transfer.py | P03 | PhotoUploader.run_once() | строки 214–331
                worked = self.run_once()
            except Exception:
                LOG.exception("Ошибка журнала передачи фотографий")
                stop_event.wait(RETRY_SECONDS)
            else:
                # Пауза составляет 0,1 с при наличии работы и 1 с при пустой очереди.
                stop_event.wait(0.1 if worked else 1.0)
