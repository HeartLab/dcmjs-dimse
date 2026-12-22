const { Association, PresentationContext } = require('./../src/Association');
const {
  AAbort,
  AAssociateAC,
  AAssociateRQ,
  AReleaseRQ,
  PDataTF,
  Pdv,
  RawPdu,
} = require('./../src/Pdu');
const { Scp, Server } = require('./../src/Server');
const {
  CEchoRequest,
  CEchoResponse,
  CFindRequest,
  CFindResponse,
  CGetRequest,
  CGetResponse,
  CStoreRequest,
  CStoreResponse,
  NActionRequest,
  NActionResponse,
  NEventReportRequest,
  NEventReportResponse,
  NGetRequest,
  NGetResponse,
} = require('./../src/Command');
const {
  AbortReason,
  AbortSource,
  PresentationContextResult,
  SopClass,
  Status,
  StorageClass,
  TransferSyntax,
  UserIdentityType,
} = require('./../src/Constants');
const Client = require('./../src/Client');
const Dataset = require('./../src/Dataset');
const log = require('./../src/log');

const http = require('http');
const net = require('net');
const tls = require('tls');
const selfSigned = require('selfsigned');
const crypto = require('crypto');
const fs = require('fs');
const mockFs = require('mock-fs');
const chai = require('chai');
const { Duplex, Writable } = require('stream');
const v8 = require('v8');
const vm = require('vm');
const expect = chai.expect;

const datasets = [
  new Dataset({
    PatientID: '12345',
    PatientName: 'JOHN^DOE',
    StudyInstanceUID: Dataset.generateDerivedUid(),
  }),
  new Dataset({
    PatientID: '54321',
    PatientName: 'JANE^DOE',
    StudyInstanceUID: Dataset.generateDerivedUid(),
  }),
];

const StreamingTempFile = 'streaming.tmp';
const StreamingPart10File = 'part10.tmp';

class RejectingScp extends Scp {
  constructor(socket, opts) {
    super(socket, opts);
    this.association = undefined;
  }
  associationRequested(association) {
    this.association = association;
    this.sendAssociationReject();
  }
}

class UserIdentityScp extends Scp {
  constructor(socket, opts) {
    super(socket, opts);
    this.association = undefined;
  }
  associationRequested(association) {
    this.association = association;
    if (
      this.association.getNegotiateUserIdentity() &&
      this.association.getUserIdentityPositiveResponseRequested()
    ) {
      if (this.association.getUserIdentityType() === UserIdentityType.Username) {
        this.association.setUserIdentityServerResponse(
          this.association.getUserIdentityPrimaryField()
        );
        this.association.setNegotiateUserIdentityServerResponse(true);
      } else {
        this.sendAssociationReject(
          RejectResult.Permanent,
          RejectSource.ServiceUser,
          RejectReason.NoReasonGiven
        );
        return;
      }
    }
    const contexts = association.getPresentationContexts();
    contexts.forEach((c) => {
      const context = association.getPresentationContext(c.id);
      if (context.getAbstractSyntaxUid() === SopClass.Verification) {
        context.setResult(PresentationContextResult.Accept, TransferSyntax.ImplicitVRLittleEndian);
      } else {
        context.setResult(PresentationContextResult.RejectAbstractSyntaxNotSupported);
      }
    });
    this.sendAssociationAccept();
  }
  cEchoRequest(request, callback) {
    const response = CEchoResponse.fromRequest(request);
    response.setStatus(Status.Success);
    callback(response);
  }
  associationReleaseRequested() {
    this.sendAssociationReleaseResponse();
  }
}

class AcceptingScp extends Scp {
  constructor(socket, opts) {
    super(socket, opts);
    this.association = undefined;
  }
  associationRequested(association) {
    this.association = association;
    const contexts = association.getPresentationContexts();
    contexts.forEach((c) => {
      const context = association.getPresentationContext(c.id);
      if (
        context.getAbstractSyntaxUid() === SopClass.Verification ||
        context.getAbstractSyntaxUid() === SopClass.StudyRootQueryRetrieveInformationModelFind ||
        context.getAbstractSyntaxUid() === SopClass.StudyRootQueryRetrieveInformationModelGet ||
        context.getAbstractSyntaxUid() === SopClass.ModalityWorklistInformationModelFind ||
        context.getAbstractSyntaxUid() === SopClass.Printer ||
        context.getAbstractSyntaxUid() === SopClass.StorageCommitmentPushModel ||
        context.getAbstractSyntaxUid() === StorageClass.MrImageStorage
      ) {
        context.setResult(PresentationContextResult.Accept, TransferSyntax.ImplicitVRLittleEndian);
      } else {
        context.setResult(PresentationContextResult.RejectAbstractSyntaxNotSupported);
      }
    });
    this.sendAssociationAccept();
  }
  cEchoRequest(request, callback) {
    const response = CEchoResponse.fromRequest(request);
    response.setStatus(Status.Success);
    callback(response);
  }
  cFindRequest(request, callback) {
    const requestDataset = request.getDataset();
    const foundDataset = datasets.find(
      (d) => d.getElement('PatientID') === requestDataset.getElement('PatientID')
    );

    const responses = [];
    if (foundDataset) {
      const response1 = CFindResponse.fromRequest(request);
      response1.setStatus(Status.Pending);
      response1.setDataset(foundDataset);
      responses.push(response1);
    }

    const response2 = CFindResponse.fromRequest(request);
    response2.setStatus(Status.Success);
    responses.push(response2);

    callback(responses);
  }
  cStoreRequest(request, callback) {
    datasets.push(request.getDataset());
    const response = CStoreResponse.fromRequest(request);
    response.setStatus(Status.Success);
    callback(response);
  }
  cGetRequest(request, callback) {
    const requestDataset = request.getDataset();
    const foundDataset = datasets.find(
      (d) => d.getElement('StudyInstanceUID') === requestDataset.getElement('StudyInstanceUID')
    );

    if (foundDataset) {
      const cStoreRequest = new CStoreRequest(foundDataset);
      this.sendRequests(cStoreRequest);
    }

    const response = CGetResponse.fromRequest(request);
    response.setStatus(Status.Success);
    callback(response);
  }
  nActionRequest(request, callback) {
    const nEventRequest = new NEventReportRequest(
      request.getRequestedSopClassUid(),
      request.getRequestedSopInstanceUid(),
      request.getActionTypeId()
    );
    const actionDataset = request.getDataset();
    const transactionUid = actionDataset.getElement('TransactionUID');
    const referencedSOPSequenceItem = actionDataset.getElement('ReferencedSOPSequence');
    const sopInstanceUid = referencedSOPSequenceItem.ReferencedSOPInstanceUID;

    nEventRequest.setDataset(
      new Dataset({
        TransactionUID: transactionUid,
        FailedSOPSequence: [
          {
            ReferencedSOPClassUID: StorageClass.MrImageStorage,
            ReferencedSOPInstanceUID: sopInstanceUid,
            FailureReason: 0x0112,
          },
        ],
      })
    );
    this.sendRequests(nEventRequest);

    const response = NActionResponse.fromRequest(request);
    response.setStatus(Status.Success);
    callback(response);
  }
  nGetRequest(request, callback) {
    const response = NGetResponse.fromRequest(request);
    const attributes = request.getAttributeIdentifierList();
    const dataset = new Dataset();
    attributes.forEach((attribute) => {
      // Echo the requested attribute name
      dataset.setElement(attribute, attribute);
    });
    response.setDataset(dataset);
    response.setStatus(Status.Success);
    callback(response);
  }
  associationReleaseRequested() {
    this.sendAssociationReleaseResponse();
  }
}

class CancelingScp extends Scp {
  constructor(socket, opts) {
    super(socket, opts);
    this.association = undefined;

    this.cancelation = {
      _canceled: false,
      _listener: (val) => {},
      setCancelation(val) {
        this._canceled = val;
        this._listener(val);
      },
      getCancelation() {
        return this._canceled;
      },
      cancelationListener: function (listener) {
        this._listener = listener;
      },
    };
  }
  associationRequested(association) {
    this.association = association;
    const contexts = association.getPresentationContexts();
    contexts.forEach((c) => {
      const context = association.getPresentationContext(c.id);
      if (context.getAbstractSyntaxUid() === SopClass.StudyRootQueryRetrieveInformationModelFind) {
        context.setResult(PresentationContextResult.Accept, TransferSyntax.ImplicitVRLittleEndian);
      } else {
        context.setResult(PresentationContextResult.RejectAbstractSyntaxNotSupported);
      }
    });
    this.sendAssociationAccept();
  }
  cFindRequest(request, callback) {
    this.cancelation.cancelationListener((val) => {
      if (val === true) {
        const response = CFindResponse.fromRequest(request);
        response.setStatus(Status.Cancel);
        callback([response]);
      }
    });
  }
  cCancelRequest(request) {
    this.cancelation.setCancelation(true);
  }
  associationReleaseRequested() {
    this.sendAssociationReleaseResponse();
  }
}

class AbortingScp extends Scp {
  constructor(socket, opts) {
    super(socket, opts);
    this.association = undefined;

    this.abortion = {
      _aborted: false,
      _listener: (val) => {},
      setAbortion(val) {
        this._aborted = val;
        this._listener(val);
      },
      getAbortion() {
        return this._aborted;
      },
      abortListener: function (listener) {
        this._listener = listener;
      },
    };
  }
  associationRequested(association) {
    this.association = association;
    const contexts = association.getPresentationContexts();
    contexts.forEach((c) => {
      const context = association.getPresentationContext(c.id);
      if (context.getAbstractSyntaxUid() === SopClass.StudyRootQueryRetrieveInformationModelFind) {
        context.setResult(PresentationContextResult.Accept, TransferSyntax.ImplicitVRLittleEndian);
      } else {
        context.setResult(PresentationContextResult.RejectAbstractSyntaxNotSupported);
      }
    });
    this.sendAssociationAccept();
  }
  cFindRequest(request, callback) {
    this.abortion.abortListener((val) => {
      if (val === true) {
        const response = CFindResponse.fromRequest(request);
        response.setStatus(
          // Abusively used here just to get feedback on the client that the association was aborted
          Status.UnrecognizedOperation
        );
        callback([response]);
      }
    });
  }
  abort(source, reason) {
    this.abortion.setAbortion(true);
  }
  associationReleaseRequested() {
    this.sendAssociationReleaseResponse();
  }
}

class StreamingScp extends Scp {
  constructor(socket, opts) {
    super(socket, opts);
    this.association = undefined;
  }
  createStoreWritableStream(acceptedPresentationContext, request) {
    return fs.createWriteStream(StreamingTempFile, { highWaterMark: 1024 });
  }
  createDatasetFromStoreWritableStream(writable, request, acceptedPresentationContext, callback) {
    writable.on('finish', () => {
      const datasetBuffer = fs.readFileSync(StreamingTempFile);
      const dataset = new Dataset(
        datasetBuffer,
        acceptedPresentationContext.getAcceptedTransferSyntaxUid()
      );
      callback(dataset);
    });
    writable.on('error', (err) => {
      callback(undefined);
    });
  }
  associationRequested(association) {
    this.association = association;
    const contexts = association.getPresentationContexts();
    contexts.forEach((c) => {
      const context = association.getPresentationContext(c.id);
      if (
        context.getAbstractSyntaxUid() === SopClass.StudyRootQueryRetrieveInformationModelGet ||
        context.getAbstractSyntaxUid() === StorageClass.MrImageStorage
      ) {
        context.setResult(PresentationContextResult.Accept, TransferSyntax.ImplicitVRLittleEndian);
      } else {
        context.setResult(PresentationContextResult.RejectAbstractSyntaxNotSupported);
      }
    });
    this.sendAssociationAccept();
  }
  cGetRequest(request, callback) {
    const dataset = Dataset.fromFile(StreamingPart10File);
    const cStoreRequest = new CStoreRequest(dataset);
    this.sendRequests(cStoreRequest);

    const response = CGetResponse.fromRequest(request);
    response.setStatus(Status.Success);
    callback(response);
  }
  cStoreRequest(request, callback) {
    const response = CStoreResponse.fromRequest(request);
    response.setStatus(Status.Success);

    const dataset = request.getDataset();
    dataset.toFile(StreamingPart10File);

    callback(response);
  }
  associationReleaseRequested() {
    this.sendAssociationReleaseResponse();
  }
}

// Slow writable used to exercise backpressure on the C-STORE streaming path.
class SlowWritable extends Writable {
  constructor({ highWaterMark, writeDelayMs }) {
    super({ highWaterMark });
    this.chunks = [];
    this.samples = [];
    this.writeDelayMs = writeDelayMs;
  }
  _write(chunk, _encoding, callback) {
    this.chunks.push(chunk);
    this.samples.push(this.writableLength);
    setTimeout(callback, this.writeDelayMs);
  }
  toBuffer() {
    return Buffer.concat(this.chunks);
  }
}

class BackpressureScp extends Scp {
  constructor(socket, opts) {
    super(socket, opts);
    this.association = undefined;

    BackpressureScp.lastSocket = socket;
    BackpressureScp.pauseCount = 0;
    BackpressureScp.resumeCount = 0;
    const origPause = socket.pause.bind(socket);
    const origResume = socket.resume.bind(socket);
    socket.pause = (...args) => {
      BackpressureScp.pauseCount++;
      return origPause(...args);
    };
    socket.resume = (...args) => {
      BackpressureScp.resumeCount++;
      return origResume(...args);
    };
  }
  createStoreWritableStream(acceptedPresentationContext, request) {
    BackpressureScp.lastWritable = new SlowWritable({
      highWaterMark: 64 * 1024,
      writeDelayMs: 10,
    });
    return BackpressureScp.lastWritable;
  }
  createDatasetFromStoreWritableStream(writable, request, acceptedPresentationContext, callback) {
    writable.on('finish', () => {
      const dataset = new Dataset(
        writable.toBuffer(),
        acceptedPresentationContext.getAcceptedTransferSyntaxUid()
      );
      callback(dataset);
    });
    writable.on('error', () => callback(undefined));
  }
  associationRequested(association) {
    this.association = association;
    const contexts = association.getPresentationContexts();
    contexts.forEach((c) => {
      const context = association.getPresentationContext(c.id);
      if (context.getAbstractSyntaxUid() === StorageClass.MrImageStorage) {
        context.setResult(PresentationContextResult.Accept, TransferSyntax.ExplicitVRLittleEndian);
      } else {
        context.setResult(PresentationContextResult.RejectAbstractSyntaxNotSupported);
      }
    });
    this.sendAssociationAccept();
  }
  cStoreRequest(request, callback) {
    const response = CStoreResponse.fromRequest(request);
    response.setStatus(Status.Success);
    callback(response);
  }
  associationReleaseRequested() {
    this.sendAssociationReleaseResponse();
  }
}

// Delays the createDatasetFromStoreWritableStream callback well beyond the
// configured pduTimeout, standing in for a long-running store consumer such as an
// S3 multipart upload committing. The finalization runs inside the suspended
// window, so the PDU timeout must not fire and the C-STORE must complete.
class SlowFinalizeScp extends Scp {
  constructor(socket, opts) {
    super(socket, opts);
    this.association = undefined;
  }
  createDatasetFromStoreWritableStream(writable, request, acceptedPresentationContext, callback) {
    setTimeout(() => {
      callback(new Dataset({}, acceptedPresentationContext.getAcceptedTransferSyntaxUid()));
    }, SlowFinalizeScp.finalizeDelayMs);
  }
  associationRequested(association) {
    this.association = association;
    const contexts = association.getPresentationContexts();
    contexts.forEach((c) => {
      const context = association.getPresentationContext(c.id);
      if (context.getAbstractSyntaxUid() === StorageClass.MrImageStorage) {
        context.setResult(PresentationContextResult.Accept, TransferSyntax.ExplicitVRLittleEndian);
      } else {
        context.setResult(PresentationContextResult.RejectAbstractSyntaxNotSupported);
      }
    });
    this.sendAssociationAccept();
  }
  cStoreRequest(request, callback) {
    const response = CStoreResponse.fromRequest(request);
    response.setStatus(Status.Success);
    callback(response);
  }
  associationReleaseRequested() {
    this.sendAssociationReleaseResponse();
  }
}
SlowFinalizeScp.finalizeDelayMs = 2500;

class LargeFindScp extends AcceptingScp {
  cFindRequest(request, callback) {
    const pending = CFindResponse.fromRequest(request);
    pending.setStatus(Status.Pending);
    pending.setDataset(new Dataset({ PatientID: '12345', PatientComments: 'A'.repeat(40000) }));
    const success = CFindResponse.fromRequest(request);
    success.setStatus(Status.Success);
    callback([pending, success]);
  }
}

class PendingScp extends AcceptingScp {
  associationRequested() {}
}

class CountingScp extends PendingScp {
  constructor(socket, opts) {
    super(socket, opts);
    this.requested = 0;
    this.abortedFrom = [];
  }
  associationRequested() {
    this.requested++;
  }
  abort() {
    this.abortedFrom.push(this.socket.remoteAddress);
  }
}

class RecordingStoreScp extends AcceptingScp {
  createStoreWritableStream() {
    return new Writable({
      write: (chunk, _enc, cb) => {
        RecordingStoreScp.writes.push(chunk.length);
        cb();
      },
    });
  }
  createDatasetFromStoreWritableStream(writable, request, context, callback) {
    callback(undefined);
  }
}
RecordingStoreScp.writes = [];

class SlowStoreScp extends AcceptingScp {
  constructor(socket, opts) {
    super(socket, opts);
    this.aborted = 0;
  }
  createStoreWritableStream() {
    return new Writable({ write: (chunk, _enc, cb) => cb(), final: () => {} });
  }
  createDatasetFromStoreWritableStream(writable, request, context, callback) {
    this.finishStore = callback;
  }
  cStoreRequest() {}
  abort() {
    this.aborted++;
  }
}

class LargeGetScp extends AcceptingScp {
  cGetRequest(request, callback) {
    const response = CGetResponse.fromRequest(request);
    response.setStatus(Status.Success);
    response.setDataset(new Dataset({ PatientComments: 'A'.repeat(32 * 1024 * 1024) }));
    callback([response]);
  }
}

class WarningFindScp extends AcceptingScp {
  cFindRequest(request) {
    const context = this.association.getAcceptedPresentationContextFromRequest(request);
    const respond = (status) => {
      const command = CFindResponse.fromRequest(request);
      command.setStatus(status);
      this._sendDimse({ context, command });
    };
    respond(Status.PendingWithWarning);
    setTimeout(() => respond(Status.PendingWithWarning), 50);
    setTimeout(() => respond(Status.Success), 100);
  }
}

const storeRequest = () =>
  new CStoreRequest(
    new Dataset({ SOPClassUID: StorageClass.MrImageStorage, SOPInstanceUID: '1.2.3' })
  );

class RawPeer {
  constructor(port, { maxPduLength = 262144, sopClass = SopClass.Verification } = {}) {
    this.pdus = [];
    this.closed = false;
    this.association = new Association('CALLINGAET', 'CALLEDAET');
    this.association.setMaxPduLength(maxPduLength);
    this.pcId = this.association.addPresentationContext(sopClass);
    this.association.addTransferSyntaxToPresentationContext(
      this.pcId,
      TransferSyntax.ImplicitVRLittleEndian
    );
    let received = Buffer.alloc(0);
    this.socket = net.connect({ port, host: '127.0.0.1', allowHalfOpen: true });
    this.socket.on('error', () => {});
    this.socket.on('close', () => (this.closed = true));
    this.socket.on('data', (data) => {
      received = Buffer.concat([received, data]);
      while (received.length >= 6 && received.length >= 6 + received.readUInt32BE(2)) {
        const end = 6 + received.readUInt32BE(2);
        this.pdus.push(received.subarray(0, end));
        received = received.subarray(end);
      }
    });
  }
  async associate() {
    this.socket.write(new AAssociateRQ(this.association).write().writePdu());
    await waitFor(() => this.pdus.length === 1);
    const raw = new RawPdu(this.pdus.shift());
    raw.readPdu();
    new AAssociateAC(this.association).read(raw);
  }
  static pData(...pdvs) {
    const pdu = new PDataTF();
    pdvs.forEach((pdv) => pdu.addPdv(pdv));
    return pdu.write().writePdu();
  }
  command(request) {
    const value = request.getCommandDataset().getDenaturalizedCommandDataset();
    return new Pdv(this.pcId, value, true, true);
  }
  data(value, last) {
    return new Pdv(this.pcId, value, false, last);
  }
}

const waitFor = async (condition) => {
  const deadline = Date.now() + 3000;
  while (!condition()) {
    if (Date.now() > deadline) {
      throw new Error(`Timed out waiting for ${condition}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
};

const withServer = async (scp, port, fn, opts) => {
  const server = new Server(scp);
  const errors = [];
  server.on('networkError', (e) => errors.push(e.message));
  server.listen(port, opts);
  try {
    await fn(server, errors);
  } finally {
    server.close();
  }
};

describe('Network', () => {
  before(() => {
    log.level = 'error';
  });

  it('should be able to reject an association', () => {
    const server = new Server(RejectingScp);
    server.listen(2101);

    let rejected = false;

    const client = new Client();
    const request = new CEchoRequest();
    client.addRequest(request);
    client.addAdditionalPresentationContext(
      new PresentationContext(
        0,
        SopClass.ModalityWorklistInformationModelFind,
        TransferSyntax.ImplicitVRLittleEndian
      )
    );
    client.addAdditionalPresentationContext(
      new PresentationContext(
        0,
        SopClass.ModalityWorklistInformationModelFind,
        TransferSyntax.ExplicitVRLittleEndian
      ),
      true
    );
    client.on('associationRejected', (reject) => {
      rejected = true;
    });
    client.on('closed', () => {
      expect(rejected).to.be.true;
      server.close();
    });
    client.send('127.0.0.1', 2101, 'CALLINGAET', 'CALLEDAET');
  });

  it('should be able to handle association with user identity', () => {
    const server = new Server(UserIdentityScp);
    server.listen(2102);

    const username = 'USERNAME';
    let serverResponse = '';

    const client = new Client();
    const request = new CEchoRequest();
    client.addRequest(request);
    client.on('associationAccepted', (association) => {
      if (association.getNegotiateUserIdentityServerResponse()) {
        serverResponse = association.getUserIdentityServerResponse();
      }
    });
    client.on('closed', () => {
      expect(username).to.be.eq(serverResponse);
      server.close();
    });
    client.send('127.0.0.1', 2102, 'CALLINGAET', 'CALLEDAET', {
      userIdentity: {
        type: UserIdentityType.Username,
        positiveResponseRequested: true,
        primaryField: username,
      },
    });
  });

  it('should correctly perform and serve a C-ECHO operation', () => {
    let status = Status.ProcessingFailure;

    const server = new Server(AcceptingScp);
    server.listen(2103);

    const client = new Client();
    const request = new CEchoRequest();
    request.on('response', (response) => {
      status = response.getStatus();
    });
    client.addRequest(request);
    client.on('closed', () => {
      expect(status).to.be.eq(Status.Success);
      server.close();
    });
    client.send('127.0.0.1', 2103, 'CALLINGAET', 'CALLEDAET');
  });

  it('should correctly perform and serve a secure C-ECHO operation (TLS)', () => {
    let status = Status.ProcessingFailure;

    const serverAttrs = [
      { name: 'commonName', value: 'DCMJS-DIMSE-SERVER' },
      { name: 'countryName', value: 'GR' },
      { name: 'organizationName', value: 'DCMJS-DIMSE' },
      { name: 'organizationalUnitName', value: 'IT' },
    ];
    const serverPems = selfSigned.generate(serverAttrs, {
      keySize: 2048,
      days: 5,
      algorithm: 'sha256',
    });

    const clientAttrs = [
      { name: 'commonName', value: 'DCMJS-DIMSE-CLIENT' },
      { name: 'countryName', value: 'GR' },
      { name: 'organizationName', value: 'DCMJS-DIMSE' },
      { name: 'organizationalUnitName', value: 'IT' },
    ];
    const clientPems = selfSigned.generate(clientAttrs, {
      keySize: 2048,
      days: 5,
      algorithm: 'sha256',
    });

    const server = new Server(AcceptingScp);
    server.listen(2104, {
      securityOptions: {
        key: serverPems.private,
        cert: serverPems.cert,
        ca: clientPems.cert,
        rejectUnauthorized: false,
        requestCert: false,
      },
    });

    const client = new Client();
    const request = new CEchoRequest();
    request.on('response', (response) => {
      status = response.getStatus();
    });
    client.addRequest(request);
    client.on('closed', () => {
      expect(status).to.be.eq(Status.Success);
      server.close();
    });
    client.send('127.0.0.1', 2104, 'CALLINGAET', 'CALLEDAET', {
      securityOptions: {
        key: clientPems.private,
        cert: clientPems.cert,
        ca: serverPems.cert,
        rejectUnauthorized: false,
        requestCert: false,
      },
    });
  });

  it('should correctly perform and serve a C-FIND operation (Study)', () => {
    const server = new Server(AcceptingScp);
    server.listen(2105);

    let ret = undefined;

    const client = new Client();
    const request = CFindRequest.createStudyFindRequest({ PatientID: '12345' });
    request.on('response', (response) => {
      if (response.getStatus() === Status.Pending) {
        ret = response.getDataset();
      }
    });
    client.addRequest(request);
    client.on('closed', () => {
      expect(ret.getElement('PatientID')).to.be.eq(datasets[0].getElement('PatientID'));
      expect(String(ret.getElement('PatientName'))).to.be.eq(
        String(datasets[0].getElement('PatientName'))
      );
      server.close();
    });
    client.send('127.0.0.1', 2105, 'CALLINGAET', 'CALLEDAET');
  });

  it('should correctly perform and serve a C-FIND operation (Worklist)', () => {
    const server = new Server(AcceptingScp);
    server.listen(2106);

    let ret = undefined;

    const client = new Client();
    const request = CFindRequest.createWorklistFindRequest({ PatientID: '54321' });
    request.on('response', (response) => {
      if (response.getStatus() === Status.Pending) {
        ret = response.getDataset();
      }
    });
    client.addRequest(request);
    client.on('closed', () => {
      expect(ret.getElement('PatientID')).to.be.eq(datasets[1].getElement('PatientID'));
      expect(String(ret.getElement('PatientName'))).to.be.eq(
        String(datasets[1].getElement('PatientName'))
      );
      server.close();
    });
    client.send('127.0.0.1', 2106, 'CALLINGAET', 'CALLEDAET');
  });

  it('should correctly perform and serve a C-STORE operation', () => {
    const server = new Server(AcceptingScp);
    server.listen(2107);

    let ret = undefined;

    const client = new Client();
    const storeRequest = new CStoreRequest(
      new Dataset({
        SOPClassUID: StorageClass.MrImageStorage,
        StudyInstanceUID: Dataset.generateDerivedUid(),
        PatientID: '45678',
        PatientName: 'JOHN^SMITH',
      })
    );
    client.addRequest(storeRequest);
    const findRequest = CFindRequest.createStudyFindRequest({ PatientID: '45678' });
    findRequest.on('response', (response) => {
      if (response.getStatus() === Status.Pending) {
        ret = response.getDataset();
      }
    });
    client.addRequest(findRequest);
    client.on('closed', () => {
      expect(ret.getElement('PatientID')).to.be.eq(datasets[2].getElement('PatientID'));
      expect(String(ret.getElement('PatientName'))).to.be.eq(
        String(datasets[2].getElement('PatientName'))
      );
      server.close();
    });
    client.send('127.0.0.1', 2107, 'CALLINGAET', 'CALLEDAET');
  });

  it('should correctly perform and serve a C-GET operation', () => {
    const server = new Server(AcceptingScp);
    server.listen(2108);

    let ret = undefined;
    const studyInstanceUid = Dataset.generateDerivedUid();

    const client = new Client();
    const storeRequest = new CStoreRequest(
      new Dataset({
        SOPClassUID: StorageClass.MrImageStorage,
        StudyInstanceUID: studyInstanceUid,
        PatientID: '76543',
        PatientName: 'JANE^DOE',
      })
    );
    client.addRequest(storeRequest);
    const getRequest = CGetRequest.createStudyGetRequest(studyInstanceUid);
    client.addRequest(getRequest);
    client.on('cStoreRequest', (request, callback) => {
      ret = request.getDataset();

      const response = CStoreResponse.fromRequest(request);
      response.setStatus(Status.Success);
      callback(response);
    });
    client.on('closed', () => {
      expect(ret.getElement('PatientID')).to.be.eq(datasets[3].getElement('PatientID'));
      expect(String(ret.getElement('PatientName'))).to.be.eq(
        String(datasets[3].getElement('PatientName'))
      );
      expect(ret.getElement('StudyInstanceUID')).to.be.eq(
        datasets[3].getElement('StudyInstanceUID')
      );
      server.close();
    });
    client.send('127.0.0.1', 2108, 'CALLINGAET', 'CALLEDAET');
  });

  it('should correctly perform and serve a N-ACTION operation', () => {
    const server = new Server(AcceptingScp);
    server.listen(2109);

    let ret = undefined;
    const sopInstanceUid = Dataset.generateDerivedUid();
    const transactionUid = Dataset.generateDerivedUid();

    const client = new Client();
    const request = new NActionRequest(
      SopClass.StorageCommitmentPushModel,
      Dataset.generateDerivedUid(),
      0x0001
    );
    request.setDataset(
      new Dataset({
        TransactionUID: transactionUid,
        ReferencedSOPSequence: [
          {
            ReferencedSOPClassUID: StorageClass.MrImageStorage,
            ReferencedSOPInstanceUID: sopInstanceUid,
          },
        ],
      })
    );
    client.addRequest(request);
    client.on('nEventReportRequest', (request, callback) => {
      ret = request.getDataset();
      const response = NEventReportResponse.fromRequest(request);
      response.setStatus(Status.Success);
      callback(response);
    });
    client.on('closed', () => {
      expect(ret.getElement('TransactionUID')).to.be.eq(transactionUid);
      const failedSOPSequenceItem = ret.getElement('FailedSOPSequence');
      expect(failedSOPSequenceItem.ReferencedSOPInstanceUID).to.be.eq(sopInstanceUid);
      expect(failedSOPSequenceItem.FailureReason).to.be.eq(0x0112);
      server.close();
    });
    client.send('127.0.0.1', 2109, 'CALLINGAET', 'CALLEDAET');
  });

  it('should correctly perform and serve a N-GET operation', () => {
    const server = new Server(AcceptingScp);
    server.listen(2110);

    let ret = undefined;

    const client = new Client();
    const request = new NGetRequest(SopClass.Printer, '1.2.840.10008.5.1.1.17', [
      'PrinterStatus',
      'PrinterName',
      'Manufacturer',
    ]);
    request.on('response', (response) => {
      if (response.getStatus() === Status.Success) {
        ret = response.getDataset();
      }
    });
    client.addRequest(request);
    client.on('closed', () => {
      // The SCP is echoing the requested attribute name
      expect(ret.getElement('PrinterStatus')).to.be.eq('PrinterStatus');
      expect(ret.getElement('PrinterName')).to.be.eq('PrinterName');
      expect(ret.getElement('Manufacturer')).to.be.eq('Manufacturer');
      server.close();
    });
    client.send('127.0.0.1', 2110, 'CALLINGAET', 'CALLEDAET');
  });

  it('should correctly perform and serve a C-CANCEL operation', () => {
    const server = new Server(CancelingScp);
    server.listen(2111);

    let canceled = false;

    const client = new Client();
    const request = CFindRequest.createStudyFindRequest({ PatientID: '12345' });
    request.on('response', (response) => {
      if (response.getStatus() === Status.Cancel) {
        canceled = true;
      }
    });
    client.addRequest(request);
    client.on('associationAccepted', (association) => {
      // Cancel after 500ms from association acceptance,
      // assuming that the SCP would have received the
      // C-FIND operation by that time
      setTimeout(() => client.cancel(request), 500);
    });
    client.on('closed', () => {
      expect(canceled).to.be.true;
      server.close();
    });
    client.send('127.0.0.1', 2111, 'CALLINGAET', 'CALLEDAET');
  });

  it('should correctly perform and serve an A-ABORT operation', () => {
    const server = new Server(AbortingScp);
    server.listen(2112);

    let aborted = false;

    const client = new Client();
    const request = CFindRequest.createStudyFindRequest({ PatientID: '12345' });
    request.on('response', (response) => {
      if (response.getStatus() === Status.UnrecognizedOperation) {
        aborted = true;
      }
    });
    client.addRequest(request);
    client.on('associationAccepted', (association) => {
      // Abort after 500ms from association acceptance,
      // assuming that the SCP would have received the
      // C-FIND operation by that time
      setTimeout(() => client.abort(AbortSource.ServiceUser, AbortReason.InvalidPduParameter), 500);
    });
    client.on('closed', () => {
      expect(aborted).to.be.true;
      server.close();
    });
    client.send('127.0.0.1', 2112, 'CALLINGAET', 'CALLEDAET');
  });

  it('should reject non-DIMSE communication (HTTP)', () => {
    let error = false;

    const server = new Server(AbortingScp);
    server.on('networkError', () => {
      error = true;
      server.close();
    });
    server.listen(2113);

    http.get('http://localhost:2113').on('error', () => {
      expect(error).to.be.true;
    });
  });

  it('should correctly perform and serve a C-STORE operation [streaming]', (done) => {
    mockFs();

    const server = new Server(StreamingScp);
    server.on('networkError', (e) => {
      throw e;
    });
    server.listen(2109);

    let ret = undefined;
    const studyInstanceUid = Dataset.generateDerivedUid();
    const width = 1024;
    const height = 1024;
    const numberOfFrames = 15;
    const randomPixels = crypto.randomBytes(numberOfFrames * width * height);
    const dataset = new Dataset(
      {
        _vrMap: {
          PixelData: 'OB',
        },
        SOPClassUID: StorageClass.MrImageStorage,
        StudyInstanceUID: studyInstanceUid,
        Rows: height,
        Columns: width,
        NumberOfFrames: numberOfFrames,
        BitsStored: 8,
        BitsAllocated: 8,
        SamplesPerPixel: 1,
        PixelRepresentation: 0,
        PhotometricInterpretation: 'MONOCHROME2',
        PixelData: [randomPixels.buffer],
      },
      TransferSyntax.ExplicitVRLittleEndian
    );

    const client = new Client();
    const storeRequest = new CStoreRequest(dataset);
    client.addRequest(storeRequest);
    const getRequest = CGetRequest.createStudyGetRequest(studyInstanceUid);
    client.addRequest(getRequest);
    client.on('cStoreRequest', (request, callback) => {
      ret = request.getDataset();
      const response = CStoreResponse.fromRequest(request);
      response.setStatus(Status.Success);
      callback(response);
    });
    client.on('closed', () => {
      expect(new Uint8Array(ret.getElement('PixelData')[0])).to.deep.equal(
        new Uint8Array(dataset.getElement('PixelData')[0])
      );
      server.close();
      log.info(`Client stats: ${client.getStatistics().toString()}`);
      log.info(`Server stats: ${server.getStatistics().toString()}`);
      mockFs.restore();
      done();
    });
    client.on('networkError', (e) => {
      throw e;
    });
    client.send('127.0.0.1', 2109, 'CALLINGAET', 'CALLEDAET');
  });

  it('should honour backpressure when writing C-STORE PDVs to a slow writable', (done) => {
    const server = new Server(BackpressureScp);
    server.on('networkError', (e) => {
      throw e;
    });
    server.listen(2114);

    const studyInstanceUid = Dataset.generateDerivedUid();
    const width = 512;
    const height = 512;
    const numberOfFrames = 16;
    // ~4 MB pixel payload, roughly 16 PDVs at the default 256 KB max PDU.
    const randomPixels = crypto.randomBytes(numberOfFrames * width * height);
    const dataset = new Dataset(
      {
        _vrMap: { PixelData: 'OB' },
        SOPClassUID: StorageClass.MrImageStorage,
        StudyInstanceUID: studyInstanceUid,
        Rows: height,
        Columns: width,
        NumberOfFrames: numberOfFrames,
        BitsStored: 8,
        BitsAllocated: 8,
        SamplesPerPixel: 1,
        PixelRepresentation: 0,
        PhotometricInterpretation: 'MONOCHROME2',
        PixelData: [randomPixels.buffer],
      },
      TransferSyntax.ExplicitVRLittleEndian
    );

    const client = new Client();
    const storeRequest = new CStoreRequest(dataset);
    client.addRequest(storeRequest);
    client.on('closed', () => {
      const w = BackpressureScp.lastWritable;
      try {
        expect(w, 'BackpressureScp createStoreWritableStream should have run').to.exist;
        const peak = Math.max(0, ...w.samples);
        expect(peak, `writableLength peaked at ${peak} bytes`).to.be.lessThan(1 * 1024 * 1024);
        expect(
          BackpressureScp.pauseCount,
          'socket.pause() should have been called when the writable backpressured'
        ).to.be.greaterThan(0);
        // pause()/resume() are now driven by stream.pipeline() internally and may
        // differ by one on teardown (a trailing resume() with no pause())
        expect(
          Math.abs(BackpressureScp.resumeCount - BackpressureScp.pauseCount),
          'resume() and pause() must stay paired within one of each other'
        ).to.be.lessThanOrEqual(1);
        server.close();
        done();
      } catch (err) {
        server.close();
        done(err);
      }
    });
    client.on('networkError', (e) => done(e));
    client.send('127.0.0.1', 2114, 'CALLINGAET', 'CALLEDAET');
  });

  it('should not trip the PDU timeout while a slow store consumer finalizes', function (done) {
    // Finalization (2500ms) deliberately outlasts pduTimeout (1000ms); without the
    // finalization-window suspension the association would be aborted mid-commit.
    this.timeout(10000);
    SlowFinalizeScp.finalizeDelayMs = 2500;

    const server = new Server(SlowFinalizeScp);
    let serverError;
    server.on('networkError', (e) => {
      serverError = e;
    });
    server.listen(2115, { pduTimeout: 1000 });

    let storeStatus;
    const client = new Client();
    const storeRequest = new CStoreRequest(
      new Dataset({
        SOPClassUID: StorageClass.MrImageStorage,
        StudyInstanceUID: Dataset.generateDerivedUid(),
        PatientID: '99999',
        PatientName: 'SLOW^FINALIZE',
      })
    );
    storeRequest.on('response', (response) => {
      storeStatus = response.getStatus();
    });
    client.addRequest(storeRequest);
    client.on('networkError', (e) => {
      server.close();
      done(e);
    });
    client.on('closed', () => {
      try {
        expect(serverError, 'server must not raise a PDU timeout during finalization').to.be
          .undefined;
        expect(storeStatus, 'C-STORE should succeed despite slow finalization').to.equal(
          Status.Success
        );
        server.close();
        done();
      } catch (err) {
        server.close();
        done(err);
      }
    });
    client.send('127.0.0.1', 2115, 'CALLINGAET', 'CALLEDAET');
  });

  it('should reject a PDU whose declared length exceeds the maximum before reading its body', (done) => {
    const server = new Server(AcceptingScp);
    let serverError;
    server.on('networkError', (e) => {
      serverError = e;
    });
    server.listen(2116);

    const socket = net.connect(2116, '127.0.0.1', () => {
      const header = Buffer.alloc(6);
      header.writeUInt8(0x04, 0);
      header.writeUInt32BE(1024 * 1024 + 1, 2);
      socket.write(header);
    });
    socket.on('error', () => {});
    socket.on('close', () => {
      try {
        expect(serverError).to.exist;
        expect(serverError.message).to.contain('PDU length 1048577 exceeds maximum 1048576');
        server.close();
        done();
      } catch (err) {
        server.close();
        done(err);
      }
    });
  });

  it('should accept a PDU of exactly the maximum length', () =>
    withServer(AcceptingScp, 2117, async () => {
      const peer = new RawPeer(2117);
      await peer.associate();
      const echo = peer.command(new CEchoRequest());
      const padding =
        1024 * 1024 - RawPeer.pData(echo, peer.data(Buffer.alloc(0), false)).length + 6;
      const pdu = RawPeer.pData(peer.data(Buffer.alloc(padding), false), echo);
      expect(pdu.readUInt32BE(2)).to.be.eq(1024 * 1024);
      peer.socket.write(pdu);
      await waitFor(() => peer.pdus.length === 1);
    }));

  [
    { proposed: 0, advertised: 262144, largestSent: undefined },
    { proposed: 6, advertised: 6, largestSent: 4096 },
    { proposed: 16384, advertised: 16384, largestSent: 16384 },
  ].forEach(({ proposed, advertised, largestSent }, i) => {
    it(`should negotiate and honour a proposed maximum PDU length of ${proposed}`, () =>
      withServer(LargeFindScp, 2130 + i, async () => {
        const peer = new RawPeer(2130 + i, {
          maxPduLength: proposed,
          sopClass: SopClass.StudyRootQueryRetrieveInformationModelFind,
        });
        await peer.associate();
        expect(peer.association.getMaxPduLength()).to.be.eq(advertised);

        const find = CFindRequest.createStudyFindRequest({ PatientID: '12345' });
        const query = find.getDataset().getDenaturalizedDataset();
        peer.socket.write(RawPeer.pData(peer.command(find), peer.data(query, true)));
        const received = () => peer.pdus.reduce((total, pdu) => total + pdu.length, 0);
        await waitFor(() => received() > 40000);
        if (largestSent) {
          const lengths = peer.pdus.map((pdu) => pdu.readUInt32BE(2));
          expect(Math.max(...lengths)).to.be.eq(largestSent);
        }
      }));
  });

  it('should not hold memory per chunk while receiving a PDU', async () => {
    v8.setFlagsFromString('--expose-gc');
    const gc = vm.runInNewContext('gc');
    const socket = new Duplex({ read() {}, write: (chunk, enc, cb) => cb() });
    socket.setTimeout = () => {};
    const scp = new AcceptingScp(socket);
    scp.on('networkError', () => {});
    socket.push(Buffer.from([0x01, 0, 0, 0x10, 0, 0]));

    gc();
    const before = process.memoryUsage().heapUsed;
    for (let i = 0; i < 300; i++) {
      for (let j = 0; j < 1000; j++) {
        socket.push(Buffer.alloc(1));
      }
      await new Promise((resolve) => setImmediate(resolve));
    }
    await waitFor(() => scp.getStatistics().getBytesReceived() === 300006);
    gc();
    const growth = process.memoryUsage().heapUsed - before;
    socket.destroy();
    expect(growth).to.be.lessThan(20 * 1024 * 1024);
  });

  it('should close a connection that sends data before its association is accepted', () =>
    withServer(PendingScp, 2121, async (server, errors) => {
      const peer = new RawPeer(2121);
      peer.socket.write(new AAssociateRQ(peer.association).write().writePdu());
      peer.socket.write(RawPeer.pData(new Pdv(peer.pcId, Buffer.alloc(10), true, false)));
      await waitFor(() => server.clients[0] && server.clients[0].socket.destroyed);
      expect(errors[0]).to.contain('before the association was accepted');
    }));

  it('should close a connection that accepts its own association request', () =>
    withServer(PendingScp, 2143, async (server, errors) => {
      const peer = new RawPeer(2143);
      const accept = new AAssociateAC(peer.association).write().writePdu();
      peer.socket.write(new AAssociateRQ(peer.association).write().writePdu());
      peer.socket.write(accept);
      await waitFor(() => server.clients[0] && server.clients[0].socket.destroyed);
      expect(errors).to.deep.equal(['PDU received before the association was accepted']);
    }));

  it('should close a client connection when the server violates the protocol', (done) => {
    const errors = [];
    let peerSocket;
    const server = net.createServer({ allowHalfOpen: true }, (socket) => {
      peerSocket = socket;
      socket.on('error', () => {});
      socket.once('data', () => {
        const association = new Association('CALLINGAET', 'CALLEDAET');
        socket.write(new AAssociateRQ(association).write().writePdu());
      });
    });
    server.listen(2144, () => {
      const client = new Client();
      client.addRequest(new CEchoRequest());
      client.on('networkError', (e) => errors.push(e.message));
      client.on('closed', () => {
        peerSocket.destroy();
        server.close();
        try {
          expect(errors).to.deep.equal(['Association already requested']);
          done();
        } catch (err) {
          done(err);
        }
      });
      client.send('127.0.0.1', 2144, 'CALLINGAET', 'CALLEDAET');
    });
  });

  it('should close a connection that requests a release without an association', () =>
    withServer(AcceptingScp, 2122, async (server, errors) => {
      const peer = new RawPeer(2122);
      peer.socket.write(Buffer.concat(Array(100).fill(new AReleaseRQ().write().writePdu())));
      await waitFor(() => server.clients[0] && server.clients[0].socket.destroyed);
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(errors).to.have.lengthOf(1);
      expect(errors[0]).to.contain('before the association was accepted');
    }));

  it('should close a connection after a single abort', () =>
    withServer(CountingScp, 2140, async (server, errors) => {
      const peer = new RawPeer(2140);
      peer.socket.write(Buffer.concat(Array(100).fill(new AAbort(0, 0).write().writePdu())));
      await waitFor(() => server.clients[0] && server.clients[0].socket.destroyed);
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(server.clients[0].abortedFrom).to.have.lengthOf(1);
      expect(server.clients[0].abortedFrom[0]).to.contain('127.0.0.1');
      expect(errors).to.be.empty;
    }));

  it('should handle an abort queued behind a store after the peer has disconnected', () =>
    withServer(SlowStoreScp, 2145, async (server) => {
      const peer = new RawPeer(2145, { sopClass: StorageClass.MrImageStorage });
      await peer.associate();
      peer.socket.end(
        Buffer.concat([
          RawPeer.pData(peer.command(storeRequest()), peer.data(Buffer.alloc(8), true)),
          new AAbort(0, 0).write().writePdu(),
        ])
      );
      const [scp] = server.clients;
      await waitFor(() => scp.finishStore && scp.socket.destroyed);
      scp.finishStore(undefined);
      await waitFor(() => scp.aborted === 1);
    }));

  it('should ignore a store dataset that completes after the connection was reset', () =>
    withServer(SlowStoreScp, 2146, async (server, errors) => {
      const peer = new RawPeer(2146, { sopClass: StorageClass.MrImageStorage });
      await peer.associate();
      peer.socket.write(
        RawPeer.pData(peer.command(storeRequest()), peer.data(Buffer.alloc(8), true))
      );
      const [scp] = server.clients;
      await waitFor(() => scp.finishStore);
      peer.socket.resetAndDestroy();
      await waitFor(() => errors.some((e) => e.includes('ECONNRESET')) && !scp.dimse);
      expect(() => scp.finishStore(undefined)).to.not.throw();
    }));

  it('should report a server that aborts without closing the connection', async () => {
    const server = net.createServer({ allowHalfOpen: true }, (socket) => {
      socket.on('error', () => {});
      socket.once('data', () => socket.write(new AAbort(0, 0).write().writePdu()));
    });
    await new Promise((resolve) => server.listen(2147, resolve));
    const events = [];
    const client = new Client();
    client.addRequest(new CEchoRequest());
    client.on('networkError', () => events.push('networkError'));
    client.on('closed', () => events.push('closed'));
    client.send('127.0.0.1', 2147, 'CALLINGAET', 'CALLEDAET', { pduTimeout: 500 });
    await waitFor(() => events.includes('closed'));
    server.close();
    expect(events).to.deep.equal(['networkError', 'closed']);
  }).timeout(5000);

  it('should receive every match from a server that does not support an optional key', async () => {
    const server = new Server(WarningFindScp);
    server.listen(2149);
    const statuses = [];
    const client = new Client();
    const find = CFindRequest.createStudyFindRequest({ PatientID: '*' });
    find.on('response', (response) => statuses.push(response.getStatus()));
    client.addRequest(find);
    let closed = false;
    client.on('closed', () => (closed = true));
    client.send('127.0.0.1', 2149, 'CALLINGAET', 'CALLEDAET');
    await waitFor(() => closed);
    server.close();
    expect(statuses).to.deep.equal([
      Status.PendingWithWarning,
      Status.PendingWithWarning,
      Status.Success,
    ]);
  });

  it('should release requests once they have completed', () =>
    withServer(AcceptingScp, 2150, async (server) => {
      const client = new Client();
      const requests = Array.from({ length: 5 }, () => new CEchoRequest());
      requests.forEach((request) => client.addRequest(request));
      let pending;
      requests[4].on('done', () => (pending = client.network.pending.length));
      client.send('127.0.0.1', 2150, 'CALLINGAET', 'CALLEDAET');
      await waitFor(() => pending !== undefined);
      expect(pending).to.equal(0);
    }));

  it('should not time out a peer that is still receiving a large instance', () =>
    withServer(
      LargeGetScp,
      2148,
      async (server, errors) => {
        const peer = new RawPeer(2148, {
          sopClass: SopClass.StudyRootQueryRetrieveInformationModelGet,
        });
        await peer.associate();
        const get = CGetRequest.createStudyGetRequest('1.2.3');
        const query = get.getDataset().getDenaturalizedDataset();
        peer.socket.write(RawPeer.pData(peer.command(get), peer.data(query, true)));
        const { socket } = server.clients[0];
        await waitFor(() => socket.writableNeedDrain);
        peer.socket.pause();
        await new Promise((resolve) => setTimeout(resolve, 2500));
        expect(errors).to.be.empty;
        expect(socket.destroyed).to.be.false;
        peer.socket.resume();
        await waitFor(() => socket.writableLength === 0);
        await waitFor(() => errors.some((e) => e.includes('Exceeded PDU timeout')));
      },
      { pduTimeout: 1000 }
    )).timeout(10000);

  it('should close a connection that requests a second association', () =>
    withServer(CountingScp, 2141, async (server, errors) => {
      const peer = new RawPeer(2141);
      const rq = new AAssociateRQ(peer.association).write().writePdu();
      peer.socket.write(Buffer.concat(Array(100).fill(rq)));
      await waitFor(() => server.clients[0] && server.clients[0].socket.destroyed);
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(server.clients[0].requested).to.be.eq(1);
      expect(errors).to.deep.equal(['Association already requested']);
    }));

  it('should close a connection whose DIMSE message never ends', () =>
    withServer(AcceptingScp, 2123, async (server, errors) => {
      const peer = new RawPeer(2123);
      await peer.associate();
      const fragment = RawPeer.pData(new Pdv(peer.pcId, Buffer.alloc(1000000), true, false));
      for (let i = 0; i < 5; i++) {
        peer.socket.write(fragment);
      }
      await waitFor(() => server.clients[0].socket.destroyed);
      expect(errors[0]).to.contain('DIMSE length exceeds maximum');
    }));

  it('should not accumulate commands that have no dataset', () =>
    withServer(AcceptingScp, 2124, async (server) => {
      const peer = new RawPeer(2124);
      await peer.associate();
      peer.socket.write(RawPeer.pData(peer.command(new CEchoRequest())));
      await waitFor(() => peer.pdus.length === 1);
      expect(server.clients[0].dimseBuffer).to.be.undefined;
    }));

  it('should stop reading from a peer that does not read its responses', () =>
    withServer(AcceptingScp, 2125, async (server) => {
      const peer = new RawPeer(2125);
      await peer.associate();
      peer.socket.pause();
      const echo = RawPeer.pData(peer.command(new CEchoRequest()));
      peer.socket.write(Buffer.concat(Array(50000).fill(echo)));
      const { socket } = server.clients[0];
      await waitFor(() => socket.writableNeedDrain);
      await new Promise((resolve) => setTimeout(resolve, 200));
      expect(socket.writableLength).to.be.lessThan(1024 * 1024);

      peer.socket.resume();
      await waitFor(() => peer.pdus.length === 50000);
    })).timeout(10000);

  it('should not write empty fragments to the store stream', () =>
    withServer(RecordingStoreScp, 2126, async () => {
      RecordingStoreScp.writes = [];
      const peer = new RawPeer(2126, { sopClass: StorageClass.MrImageStorage });
      await peer.associate();
      const store = new CStoreRequest(
        new Dataset({ SOPClassUID: StorageClass.MrImageStorage, SOPInstanceUID: '1.2.3' })
      );
      const empty = peer.data(Buffer.alloc(0), false);
      peer.socket.write(
        RawPeer.pData(
          peer.command(store),
          empty,
          peer.data(Buffer.alloc(8), false),
          empty,
          peer.data(Buffer.alloc(0), true)
        )
      );
      await waitFor(() => peer.pdus.length === 1);
      expect(RecordingStoreScp.writes).to.deep.equal([8]);
    }));

  it('should close a connection that never sends an association request', function (done) {
    this.timeout(5000);
    const server = new Server(AcceptingScp);
    let serverError;
    server.on('networkError', (e) => {
      serverError = e;
    });
    server.listen(2119, { associationTimeout: 1000 });

    const socket = net.connect(2119, '127.0.0.1');
    socket.on('error', () => {});
    socket.on('close', () => {
      try {
        expect(serverError).to.exist;
        expect(serverError.message).to.contain('Exceeded association timeout');
        server.close();
        done();
      } catch (err) {
        server.close();
        done(err);
      }
    });
  });

  it('should close a connection that trickles bytes without completing an association', () =>
    withServer(
      AcceptingScp,
      2127,
      async (server, errors) => {
        const peer = new RawPeer(2127);
        peer.socket.write(Buffer.from([0x01, 0, 0, 0x10, 0, 0]));
        const trickle = setInterval(() => peer.socket.write(Buffer.alloc(1)), 100);
        try {
          await waitFor(() => errors.length > 0);
        } finally {
          clearInterval(trickle);
        }
        expect(errors[0]).to.contain('Exceeded association timeout');
        expect(server.clients[0].socket.destroyed).to.be.true;
      },
      { associationTimeout: 1000 }
    )).timeout(5000);

  it('should not apply the association timeout to an accepted association', () =>
    withServer(
      AcceptingScp,
      2128,
      async (server, errors) => {
        const peer = new RawPeer(2128);
        await peer.associate();
        await new Promise((resolve) => setTimeout(resolve, 1500));
        expect(errors).to.be.empty;
        expect(server.clients[0].socket.destroyed).to.be.false;
      },
      { associationTimeout: 200 }
    )).timeout(5000);

  it('should limit concurrent connections per remote address', () =>
    withServer(
      AcceptingScp,
      2129,
      async () => {
        const first = new RawPeer(2129);
        await first.associate();
        const second = new RawPeer(2129);
        await second.associate();

        const refused = new RawPeer(2129);
        let ended = false;
        refused.socket.on('end', () => (ended = true));
        await waitFor(() => ended || refused.closed);
        expect(first.closed || second.closed).to.be.false;

        first.socket.destroy();
        await new Promise((resolve) => setTimeout(resolve, 50));
        await new RawPeer(2129).associate();
      },
      { maxConnectionsPerIp: 2 }
    ));

  it('should count unfinished TLS handshakes towards the connection limit', () => {
    const pems = selfSigned.generate([{ name: 'commonName', value: 'localhost' }], {
      keySize: 2048,
    });
    const connectTls = () =>
      new Promise((resolve) => {
        const socket = tls.connect({ port: 2142, host: '127.0.0.1', rejectUnauthorized: false });
        socket.on('error', () => resolve(undefined));
        socket.on('close', () => resolve(undefined));
        socket.on('secureConnect', () => resolve(socket));
      });
    return withServer(
      PendingScp,
      2142,
      async () => {
        const unfinished = [net.connect(2142, '127.0.0.1'), net.connect(2142, '127.0.0.1')];
        await Promise.all(unfinished.map((s) => new Promise((r) => s.once('connect', r))));
        expect(await connectTls()).to.be.undefined;

        unfinished.forEach((socket) => socket.destroy());
        for (let i = 0; i < 5; i++) {
          await new Promise((resolve) => setTimeout(resolve, 50));
          const socket = await connectTls();
          expect(socket, `connection ${i} after the others closed`).to.exist;
          socket.destroy();
        }
      },
      { maxConnectionsPerIp: 2, securityOptions: { key: pems.private, cert: pems.cert } }
    );
  });

  it('should destroy a connection on socket inactivity even if the peer never closes it', function (done) {
    this.timeout(5000);
    const server = new Server(AcceptingScp);
    server.on('networkError', () => {
      setTimeout(() => {
        server.server.getConnections((err, count) => {
          server.close();
          socket.destroy();
          try {
            expect(count).to.be.eq(0);
            done();
          } catch (e) {
            done(e);
          }
        });
      }, 200);
    });
    server.listen(2120, { connectTimeout: 500, associationTimeout: 10000 });

    const socket = net.connect({ port: 2120, host: '127.0.0.1', allowHalfOpen: true });
    socket.on('error', () => {});
  });
});
