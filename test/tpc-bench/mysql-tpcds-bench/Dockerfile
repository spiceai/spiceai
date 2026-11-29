FROM mysql:26.10.0@sha256:9092489f49fb59c4ba6c1425c6a59f71f864f24bf4339a5a26b718adc7a8b343

ENV MYSQL_ROOT_PASSWORD=root

COPY backup_*.sql /docker-entrypoint-initdb.d/

COPY ./conf.d/my.cnf /etc/mysql/conf.d/my.cnf

EXPOSE 3306