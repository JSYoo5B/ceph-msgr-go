def errno_of(ioctx, oid):
    try:
        ioctx.stat(oid)
        return 0
    except rados.ObjectNotFound:
        return 2


def error_number(error):
    number = getattr(error, 'errno', None)
    if not isinstance(number, int) or number == 0:
        raise error
    return abs(number)
