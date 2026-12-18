# SQL Server to SQLite Converter

> **Disclaimer:** I'm not the author of the original code nor this readme.
> Original source: <http://www.codeproject.com/Articles/26932/Convert-SQL-Server-DB-to-SQLite-DB>

## Introduction

I needed to convert the existing SQL server databases to SQLite databases as part of a DB migration program and did not find any decent free converter to do the job.

This is my attempt to solve the problem. I should warn you though that I did not have much time to test it on too many databases. In any case - the source code is very well documented and easy to understand, so if you do have a problem it should be relatively easy to fix. (Please send me the fixed source code. If you do so, I can update the software so that everybody can enjoy it.)

## Using the code

The code is split between a dataaccess project (class library) that contains the conversion code itself and a converter project (Avalonia UI, runs on Windows and Linux) that drives the conversion code and provides a simple UI for user interaction.

The main class that performs the conversion is the `SqlServerToSQLite` class. It does the conversion by doing the following steps:

1. Reading the designated SQL server schema and preparing a list of `TableSchema` objects that contain the schema for each and every SQL server table (and associated structures like indexes).
2. Preparing an empty sqlite database file with the schema that was read from SQL server. In this step, the code may alter few SQL-server types that are not supported directly in sqlite.
3. Copying rows for each table from the SQL server database to the sqlite database.

Basically, that's it!

## Linux

Extract the `linux-x64` archive and run `./Converter`. A desktop session (X11, or Wayland with XWayland) is needed, as well as the ICU, fontconfig, libICE and libSM libraries, which most desktop distributions already include. On Ubuntu 24.04 they can be installed with:

```sh
sudo apt install libicu74 libfontconfig1 libice6 libsm6
```

Integrated security needs a working Kerberos setup on Linux. Without it, untick "Integrated security" and use a SQL Server login.

## Self-signed certificates

If connecting fails because the certificate of the SQL Server is not trusted, tick "Trust server certificate". Only do this for servers and networks you trust, as the identity of the server is then no longer verified.

## Points of interest

In order to read the SQL server DB schema, I was mainly using the pseudo `information_schema.table` table. You can find more information about it on the Internet if you want.

## License

This project is licensed under the [MIT License](LICENSE).

It is based on [Convert SQL Server DB to SQLite DB](https://www.codeproject.com/Articles/26932/Convert-SQL-Server-DB-to-SQLite-DB) by Liron Levi, published as public domain, and on [mssql2sqlite](https://github.com/GrimaceOfDespair/mssql2sqlite) by GrimaceOfDespair.
