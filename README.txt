Homework 1 - Hadoop MapReduce
Author: Yeyoung Kim
Date: 3 Oct 2025

JAR Files:
- part1.jar
- part2.jar

Source Files:
- q1.java (Q1: part a, b, c)
- q2.java (Q2: part a, b)

Inputs (HDFS paths)
- /inputA  → Q1 dataset (q1_dataset.txt)
- /inputB  → Q2 dataset (q2_dataset.txt)

How to Run (from Windows PowerShell)
Q1:
docker exec -it resourcemanager hadoop jar /tmp/part1.jar /inputA /q1_output_A A
docker exec -it resourcemanager hadoop jar /tmp/part1.jar /inputA /q1_output_B B
docker exec -it resourcemanager hadoop jar /tmp/part1.jar /inputA /q1_output_C C

Q2:
docker exec -it resourcemanager hadoop jar /tmp/part2.jar /inputB /q2_output_A A
docker exec -it resourcemanager hadoop jar /tmp/part2.jar /q2_output_A /q2_output_B B

Quick Overview (from Windows PowerShell) - No exporting needed
docker exec -it resourcemanager hdfs dfs -cat /q1_output_A/part-r-00000 | Select-Object -First 5
docker exec -it resourcemanager hdfs dfs -cat /q1_output_B/part-r-00000 | Select-Object -First 5
docker exec -it resourcemanager hdfs dfs -cat /q1_output_C/part-r-00000 | Select-Object -First 5
docker exec -it resourcemanager hdfs dfs -cat /q2_output_A/part-r-00000 | Select-Object -First 5
docker exec -it resourcemanager hdfs dfs -cat /q2_output_B/part-r-00000 | Select-Object -First 5

If Output Directory Already Exists, do this:
docker exec -it resourcemanager hdfs dfs -rm -r -skipTrash /q1_output_A /q1_output_B /q1_output_C
docker exec -it resourcemanager hdfs dfs -rm -r -skipTrash /q2_output_A /q2_output_B