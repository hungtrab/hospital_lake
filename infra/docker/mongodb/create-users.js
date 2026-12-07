// Runs once, when the MongoDB data directory is empty (docker-entrypoint-initdb.d).
// hospital_writer: Spark stream and backfill. hospital_reader: the website (read only).
const name = process.env.MONGO_DATABASE || 'hospital';
const target = db.getSiblingDB(name);
for (const [user, role, variable] of [['hospital_writer', 'readWrite', 'MONGO_WRITER_PASSWORD'],
                                      ['hospital_reader', 'read', 'MONGO_READER_PASSWORD']]) {
  const pwd = process.env[variable];
  if (!pwd) throw new Error(variable + ' must be set');
  target.createUser({user, pwd, roles: [{role, db: name}]});
}
target.createCollection('events');
