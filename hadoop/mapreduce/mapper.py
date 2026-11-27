import sys
import csv

reader = csv.reader(sys.stdin) #دریافت داده های ورودی از هدوپ و خواندشان

for row in reader:
    if row[0] == "VendorID":
        continue

    # استخراج تاریخ و مسافت سفر
    trip_date = row[14]
    trip_distance = float(row[3])

    # ارسال کلید و مقدار
    print("{}\t{}".format(trip_date, trip_distance))