// Healthy once this node is a writable primary. Also initiates the replica set
// on first start, which cannot be done from an init script.
const admin = new Mongo("mongodb://mongodb:27017/?directConnection=true").getDB("admin");
admin.auth(process.env.MONGO_INITDB_ROOT_USERNAME, process.env.MONGO_INITDB_ROOT_PASSWORD);
try {
  admin.runCommand({ replSetGetStatus: 1 });
} catch (e) {
  if (e.codeName !== "NotYetInitialized") throw e;
  admin.runCommand({ replSetInitiate: { _id: "rs0", members: [{ _id: 0, host: "mongodb:27017" }] } });
}
quit(admin.hello().isWritablePrimary ? 0 : 1);
