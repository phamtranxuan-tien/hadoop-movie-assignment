# Hadoop Movie Analytics Assignment

## Môi trường
- Ubuntu on WSL2
- OpenJDK 11
- Hadoop 3.4.3

## Dữ liệu
- movies.txt
- ratings_1.txt
- ratings_2.txt
- users.txt

## Các bài đã làm

### Bài 1
- File: `src/MovieStatsJob.java`
- Kết quả: `output/bai1/bai1_result.txt`

### Bài 2
- File: `src/GenreStatsJob.java`
- Kết quả: `output/bai2/bai2_result.txt`

### Bài 3
- File: `src/GenderStatsJob.java`
- Kết quả: `output/bai3/bai3_result.txt`

### Bài 4
- File: `src/AgeGroupStatsJob.java`
- Kết quả: `output/bai4/bai4_result.txt`

## Cách biên dịch
```bash
mkdir -p classes
javac -classpath "$(hadoop classpath)" -d classes src/*.java
jar -cvf movie-analytics.jar -C classes/ .
