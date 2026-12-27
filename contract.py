"""Shared input contract for the local runner and PySpark."""
import re
from datetime import datetime
import calendar

FIELDS = "employee_id,period,department_id,days_paid,basic,hra,allowance,pf,tax,modified,seq".split(",")
KEYS = "employee_id,period".split(",")
MONEY = "basic hra allowance pf tax".split()
NUMBERS = MONEY + ['seq', 'days_paid']
DIMS = {'departments': ['department_id', 'department']}


def normalize(raw):
    if set(raw) != set(FIELDS) or not all(isinstance(x, str) and x.strip() for x in raw.values()):
        raise ValueError("missing or extra fields")
    row = {k: v.strip() for k, v in raw.items()}
    stamp = datetime.strptime(row["modified"], "%Y-%m-%dT%H:%M:%SZ")
    if stamp.strftime("%Y-%m-%dT%H:%M:%SZ") != row["modified"]:
        raise ValueError("noncanonical UTC timestamp")
    if not re.fullmatch("[0-9]{1,12}", row["seq"]):
        raise ValueError("invalid sequence")
    row["seq"] = int(row["seq"])
    for name in MONEY:
        if not re.fullmatch(r"[0-9]{1,16}(?:[.][0-9]{1,2})?", row[name]):
            raise ValueError("invalid " + name)
        whole, _, fraction = row[name].partition(".")
        row[name] = int(whole) * 100 + int(fraction.ljust(2, "0"))
    period = datetime.strptime(row["period"], "%Y-%m")
    if not re.fullmatch("[0-9]{1,2}", row["days_paid"]):
        raise ValueError("invalid paid days")
    days = int(row["days_paid"])
    if period.strftime("%Y-%m") != row["period"] or not 0 <= days <= calendar.monthrange(period.year, period.month)[1]:
        raise ValueError("invalid pay period or days")
    row["days_paid"] = days
    if row["basic"] + row["hra"] + row["allowance"] < row["pf"] + row["tax"]:
        raise ValueError("negative net pay")
    return row
