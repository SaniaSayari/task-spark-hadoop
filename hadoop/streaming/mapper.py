import sys
import csv

reader = csv.reader(sys.stdin)

for row in reader:
    if not row or row[0] == "VendorID":
        continue

    duration = float(row[15]) #استخراج فیلد مدت زمان سفر

    if duration < 5:
        category = "00-05 min"
    elif duration < 10:
        category = "05-10 min"
    elif duration < 20:
        category = "10-20 min"
    elif duration < 30:
        category = "20-30 min"
    elif duration < 60:
        category = "30-60 min"
    else:
        category = "60+ min"

    print("{}\t1".format(category))