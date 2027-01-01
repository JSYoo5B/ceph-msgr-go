def lstr(value):
    data = value.encode()
    return struct.pack('<I', len(data)) + data
