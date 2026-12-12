-- Host-side psql entry point. access.sh streams these same files into the local container.
\ir access-main.sql
\ir ../bootstrap-main-runtime-grants.sql
\ir access-owner-start.sql
\ir ../../backend/src/db/owner-auth.sql
\ir access-owner.sql
