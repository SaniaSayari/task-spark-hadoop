import sys

current_category = None
total_count = 0

for line in sys.stdin:
    category, count = line.strip().split("\t")
    count = int(count)

    if current_category is not None and current_category != category:
        print("{}\t{}".format(current_category, total_count))
        total_count = 0

    current_category = category
    total_count += count

if current_category is not None:
    print("{}\t{}".format(current_category, total_count))