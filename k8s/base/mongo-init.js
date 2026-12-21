/* global db */ // mongosh
// Runs once, when the mongo container starts on an empty volume (the image runs every
// script in /docker-entrypoint-initdb.d as the root user). The app gets its own user,
// limited to its database: readWrite covers inserts, createCollection and createIndex.
db.getSiblingDB('sensorgrid').createUser({
  user: 'sensorgrid',
  pwd: process.env.MONGO_APP_PASSWORD,
  roles: [{ role: 'readWrite', db: 'sensorgrid' }],
});
