def text(value):
    return value.decode('utf-8') if isinstance(value, bytes) else value
