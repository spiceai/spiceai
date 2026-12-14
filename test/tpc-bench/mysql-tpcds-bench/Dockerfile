FROM mysql:26.10.0@sha256:93c94e990e630c23f5ad4858b2c0484db7679c931b5cde924783c0cdc312223e

ENV MYSQL_ROOT_PASSWORD=root

COPY backup_*.sql /docker-entrypoint-initdb.d/

COPY ./conf.d/my.cnf /etc/mysql/conf.d/my.cnf

EXPOSE 3306