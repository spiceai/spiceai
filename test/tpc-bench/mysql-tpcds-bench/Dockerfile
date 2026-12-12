FROM mysql:26.10.0@sha256:144d9b5b956be348519c6f034d80eb62757c737a5b8991fb4e49bb941b28939d

ENV MYSQL_ROOT_PASSWORD=root

COPY backup_*.sql /docker-entrypoint-initdb.d/

COPY ./conf.d/my.cnf /etc/mysql/conf.d/my.cnf

EXPOSE 3306