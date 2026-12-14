import "dotenv/config"; // loads variables from .env into proccess.env
import { definePrismaConfig }   from "prisma/config"; // wrapper that type-checks the config
import { defineConfig as ormConfig, postgres16, postgresDriver } from "@prisma/orm-postgres/config"; // 
import { check } from "@prisma/orm-postgres/contract-builder";

export default definePrismaConfig({
    orm: ormConfig({
        contract:{
            path: "./prisma/contract.prisma",
            // features the contract needs from PostgreSQL 16 and from the `pg`driver
            requiredCapabilities: [...postgres16, ...postgresDriver]!,
        },
        db: {
            // connection string used by `db.init`, `migration plan` and `db migrate`
            connection: process.env["DATABASE_URL"]!,
        },
    }),
    skills: {
        check: false, // silence the notice about installing AI agent skill files
    },
}); 