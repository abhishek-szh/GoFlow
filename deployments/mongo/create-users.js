// Runs once, when the data volume is first created. Each service gets a login
// that can only use its own database.
for (const service of ["gateway", "order", "inventory", "payment", "notification"]) {
  const name = `goflow_${service}`;
  db.getSiblingDB(name).createUser({
    user: service,
    pwd: process.env[`MONGO_${service.toUpperCase()}_PASSWORD`],
    roles: [{ role: "readWrite", db: name }],
  });
}
