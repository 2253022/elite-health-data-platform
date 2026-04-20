def validate(record):
    if not record:
        return False
    if "country" not in record:
        return False
    if record["value"] < 0:
        return False
    return True
