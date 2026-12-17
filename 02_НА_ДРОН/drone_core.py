"""Параметры исполнителя и расчёт шагов задания в системах map и aruco_map.

На ноутбуке сервер рассчитывает такой же маршрут для предпросмотра.
На борту каждый шаг рассчитывается от полученной позиции и курса.
"""

import copy
import math
from dataclasses import asdict, dataclass


class ValidationError(ValueError):
    pass


@dataclass(frozen=True)
class Limits:
    """Параметры расчёта маршрута и обмена с исполнителем."""
    speed_default: float = 0.5                 # Скорость без указания в задании, м/с.
    wait_max: float = 60.0                     # Наибольшая длительность одного ожидания, с.
    max_commands: int = 30                     # Число шагов одного плана, шт.
    position_tolerance: float = 0.2            # Точность прибытия по расстоянию, м.
    yaw_tolerance_deg: float = 5.0             # Допуск курса при прибытии, градусы.
    preview_position_tolerance: float = 0.3    # Допуск позиции после предпросмотра, м.
    preview_yaw_tolerance_deg: float = 10.0    # Допуск курса после предпросмотра, градусы.
    link_timeout: float = 3.0                  # Предельный перерыв обмена, с.
    operation_timeout: float = 60.0            # Ожидание подтверждения манёвра, с.

    def to_dict(self):
        """Возвращает настройки для обмена с пультом и сохранения в плане."""
        return asdict(self)


DEFAULT_LIMITS = Limits()


# Единицы полей. altitude, x, y, z, forward, left, up — м. speed — м/с.
# duration — с. angle — градусы. rgb — три целых числа от 0 до 255.
# Параметры команд по умолчанию совпадают на пульте и на борту.
FIELDS = {
    'TAKEOFF': {'altitude': 1.0},
    'GOTO': {'x': None, 'y': None, 'z': None, 'speed': 0.5},
    'MOVE_BODY': {'forward': 0.0, 'left': 0.0, 'up': 0.0, 'speed': 0.5},
    'WAIT': {'duration': 2.0},
    'ROTATE': {'angle': None},
    'RETURN_HOME': {'speed': 0.5},
    'LED_CONTROL': {'rgb': None},
    'CAMERA_SHOT': {},
    'LAND': {},
}
REQUIRED = {'GOTO': ('x', 'y'), 'ROTATE': ('angle',), 'LED_CONTROL': ('rgb',)}


def number(value, name):
    """Проверяет конечное число value, возвращает float. Имя name уточняет ошибку оператора."""
    if type(value) in (int, float):
        try:
            if math.isfinite(value):
                return float(value)
        except OverflowError:
            pass
    raise ValidationError('%s: требуется конечное число' % name)


def wrap_yaw(value):
    """Приводит курс в радианах к интервалу от −π включительно до π исключительно."""
    return (value + math.pi) % (2 * math.pi) - math.pi


def from_ros_pose(pose, origin):
    """Переводит положение и курс ROS в неподвижные оси старта. Высота остаётся в исходной системе."""
    dx, dy = pose['x'] - origin['x'], pose['y'] - origin['y']
    c, s = math.cos(origin['yaw']), math.sin(origin['yaw'])
    return dict(x=s * dx - c * dy, y=c * dx + s * dy, z=pose['z'],
                yaw=wrap_yaw(pose['yaw'] - origin['yaw'] + math.pi / 2))


def to_ros_pose(target, origin):
    """Обратное преобразование. +X направлен вправо, +Y вперёд по курсу на старте."""
    c, s = math.cos(origin['yaw']), math.sin(origin['yaw'])
    x, y = target['x'], target['y']
    return dict(x=origin['x'] + s * x + c * y, y=origin['y'] - c * x + s * y,
                z=target['z'], yaw=wrap_yaw(target['yaw'] - math.pi / 2 + origin['yaw']),
                frame_id=target['frame_id'])


def snapshot_basis(snapshot):
    """Из телеметрии копирует поля, по которым будет проверяться актуальность плана."""
    keys = ('session_id', 'recovery_epoch', 'frame_id', 'xy_frame', 'start_id', 'launch_pose',
            'state', 'connected', 'armed', 'landed', 'x', 'y', 'z', 'yaw', 'home')
    return {k: copy.deepcopy(snapshot.get(k)) for k in keys}


def validate_plan(raw, snapshot, limits=DEFAULT_LIMITS):
    """По JSON и телеметрии строит проверенные шаги, координаты для карты и предупреждения."""

    if not isinstance(raw, dict) or set(raw) != {'commands'} or not isinstance(raw.get('commands'), list):
        raise ValidationError('Ожидается объект только с массивом commands.')
    if not 1 <= len(raw['commands']) <= limits.max_commands:
        raise ValidationError('Нужно от 1 до %d распознанных действий. Уточните команду.' % limits.max_commands)
    x, y, z, yaw = (number(snapshot.get(k), k) for k in ('x', 'y', 'z', 'yaw'))
    airborne = snapshot.get('state') == 'AIRBORNE'
    frame = snapshot.get('frame_id')
    if snapshot.get('xy_frame') != 'takeoff' or not snapshot.get('start_id'):
        raise ValidationError('Нет системы отсчёта от взлёта. Обновите программу на борту и на ноутбуке.')
    if frame not in ('map', 'aruco_map') or (not airborne and frame != 'map'):
        raise ValidationError('Не получена нужная система координат. Проверьте версию исполнителя и карту ArUco.')
    deferred = False

    home = copy.deepcopy(snapshot.get('home'))
    commands, preview, warnings = [], [], []
    for index, original in enumerate(raw['commands']):
        if not isinstance(original, dict):
            raise ValidationError('Шаг %d должен быть объектом.' % (index + 1))
        action = original.get('action')
        if not isinstance(action, str) or action not in FIELDS:
            raise ValidationError('Неизвестное действие: %s.' % action)
        extras = set(original) - set(FIELDS[action]) - {'action'}
        if extras:
            raise ValidationError('%s: лишние поля %s.' % (action, ', '.join(sorted(extras))))
        if any(k not in original for k in REQUIRED.get(action, ())):
            raise ValidationError('%s: отсутствует обязательный параметр.' % action)
        # Горизонтальные оси общие до и после распознавания. Абсолютная Z карты
        # и точная поза для исполнения будут известны после взлёта.
        if airborne and frame == 'map' and action in ('GOTO', 'MOVE_BODY', 'ROTATE', 'RETURN_HOME'):
            if snapshot.get('state') == 'AIRBORNE':
                raise ValidationError('Дождитесь координат aruco_map для манёвра.')
            frame, deferred = 'aruco_map', True
            z = None
            warnings.append('После взлёта в body исполнитель дождётся привязки к aruco_map. '
                            'Ноль X и Y остаётся в точке взлёта.')
        cmd = {'action': action}
        for field, default in FIELDS[action].items():
            value = original.get(field, limits.speed_default if field == 'speed' else default)
            if field == 'rgb':
                if not isinstance(value, list) or len(value) != 3 or any(type(v) is not int or not 0 <= v <= 255 for v in value):
                    raise ValidationError('RGB: нужны ровно три целых числа от 0 до 255.')
                cmd[field] = list(value)
            elif action == 'GOTO' and field == 'z' and value is None:
                cmd[field] = None if deferred else z
            else:
                cmd[field] = number(value, '%s.%s' % (action, field))
            if field not in original and field in ('altitude', 'duration', 'speed'):
                warnings.append('Шаг %d: %s = %g по умолчанию.' % (index + 1, field, cmd[field]))
        if 'speed' in cmd and cmd['speed'] <= 0:
            raise ValidationError('Скорость движения должна быть положительной.')

        if action in ('GOTO', 'MOVE_BODY', 'WAIT', 'ROTATE', 'RETURN_HOME', 'LAND') and not airborne:
            raise ValidationError('%s доступно только после подтверждённого взлёта.' % action)
        if action == 'TAKEOFF':
            if airborne:
                raise ValidationError('Повторный взлёт запрещён: дрон уже в воздухе или взлёт есть в плане.')
            if cmd['altitude'] <= 0:
                raise ValidationError('Высота подъёма при взлёте должна быть положительной.')

            home = {'x': x, 'y': y, 'z': z}
            # Команда взлёта в body задаёт подъём. Для карты и подтверждения нужна итоговая Z в map.
            z += cmd['altitude']
            airborne = True
        elif action == 'GOTO':
            x, y = cmd['x'], cmd['y']
            if cmd['z'] is not None:
                z = cmd['z']
        elif action == 'MOVE_BODY':
            forward, left = cmd['forward'], cmd['left']
            x += math.cos(yaw) * forward - math.sin(yaw) * left
            y += math.sin(yaw) * forward + math.cos(yaw) * left
            if z is not None:
                z += cmd['up']
            if forward == left == cmd['up'] == 0:
                raise ValidationError('Укажите ненулевое относительное перемещение.')
        elif action == 'ROTATE':
            if not -180 <= cmd['angle'] <= 180:
                raise ValidationError('Угол одного поворота должен быть от −180° до +180°.')
            yaw = wrap_yaw(yaw + math.radians(cmd['angle']))
        elif action == 'WAIT':
            if not 0 <= cmd['duration'] <= limits.wait_max:
                raise ValidationError('Ожидание должно быть от 0 до %g секунд.' % limits.wait_max)
        elif action == 'RETURN_HOME':
            if not isinstance(home, dict):
                raise ValidationError('Точка взлёта неизвестна. Возврат домой недоступен.')
            x, y = number(home.get('x'), 'home.x'), number(home.get('y'), 'home.y')
        elif action == 'LAND':
            if index != len(raw['commands']) - 1:
                raise ValidationError('LAND должен завершать задание. Порядок автоматически не меняется.')
            z = number(home.get('z', 0.0), 'home.z') if isinstance(home, dict) and not deferred else None
            airborne = False
        # Для карты и ROS нужны конечные координаты, в том числе после сложения смещений.
        if not all(math.isfinite(v) for v in (x, y, z, yaw) if v is not None):
            raise ValidationError('Не удалось вычислить координаты шага %d.' % (index + 1))

        commands.append(cmd)
        point = {'index': index, 'action': action, 'frame_id': frame, 'xy_frame': 'takeoff',
                 'x': x, 'y': y, 'z': z, 'yaw': yaw}
        if deferred:
            point['deferred'] = dict(cmd)
        preview.append(point)
    return {'commands': commands, 'preview': preview, 'warnings': warnings,
            'basis': snapshot_basis(snapshot), 'ends_airborne': airborne}
