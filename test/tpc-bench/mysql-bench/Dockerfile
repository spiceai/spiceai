FROM mysql:26.10.0@sha256:b2d806b60b499a55279a781a292f057263190c4a769e81cd18af013b31ebee92

ENV MYSQL_ROOT_PASSWORD=root

COPY backup_*.sql /docker-entrypoint-initdb.d/

COPY ./conf.d/my.cnf /etc/mysql/conf.d/my.cnf

EXPOSE 3306