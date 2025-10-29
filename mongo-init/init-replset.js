// Initiate a single-node replica set so change streams are available
rs.initiate({ _id: "rs0", members: [{ _id: 0, host: "localhost:27017" }] });
