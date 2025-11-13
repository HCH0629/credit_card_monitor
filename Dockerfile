# 使用官方的 Flink 1.17.2 映像檔作為基礎
# FROM flink:1.17.2-scala_2.12-java11
# FROM apache/flink:1.19-scala_2.12-java17
FROM apache/flink:2.1.0-scala_2.12-java11
# FROM apache/flink:1.20.3-scala_2.12-java11
# FROM apache/flink:1.17.2-scala_2.12-java11
# FROM flink:1.20.3-scala_2.12-java8
# FROM apache/flink:latest
# 安裝 Python 環境與 pip 工具
# 透過 apt-get 更新套件列表，並安裝 python3 和 python3-pip
RUN apt-get update && \
    apt-get install -y python3 python3-pip
    

# 建立一個軟連結 (soft link)，讓 'python' 指令指向 'python3'，這樣 Flink 就能成功找到它需要的 Python 執行檔
RUN ln -s /usr/bin/python3 /usr/bin/python

# 複製 requirements.txt 並安裝 Python 依賴
COPY requirements.txt .

# 使用 pip3 來明確指定我們要用的是 Python 3 的 pip 工具
RUN pip3 install --no-cache-dir -r requirements.txt