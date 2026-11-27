import sys

current_date = None
trip_count = 0
total_distance = 0.0

for line in sys.stdin:
    trip_date, distance = line.strip().split("\t")
    distance = float(distance)

    # در صورت تغییر تاریخ، نتیجه روز قبلی چاپ شود
    if current_date is not None and current_date != trip_date:
        average_distance = total_distance / trip_count

        print("{}\t{}\t{:.2f}".format(
            current_date, trip_count, average_distance
        ))

        trip_count = 0
        total_distance = 0.0

    # محاسبه تعداد و مجموع مسافت سفرها
    current_date = trip_date
    trip_count += 1
    total_distance += distance

# چاپ نتیجه آخرین روز
if current_date is not None:
    average_distance = total_distance / trip_count

    print("{}\t{}\t{:.2f}".format(
        current_date, trip_count, average_distance
    ))