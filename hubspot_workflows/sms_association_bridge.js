// =============================================================================
// Workflow 5: SMS Association Bridge (v2)
// When activity is logged on a contact, associate ALL unassociated SMS
// communications to the correct transaction using time-window matching.
//
// Trigger: "Last activity date" property change, with re-enrollment.
//
// v1 only linked the most recent SMS. v2 loops all unassociated SMS and
// matches each only when exactly one transaction window contains the SMS
// timestamp. Ambiguous and nearest-date guesses are deliberately left
// unassociated for human review.
// =============================================================================

const hubspot = require('@hubspot/api-client');

const TRANSACTION_OBJECT_TYPE = '2-221504511';
const STATUS_PROPERTY = 'transaction_status_caramel';
const SMS_TO_TRANSACTION_CATEGORY = 'USER_DEFINED';
const SMS_TO_TRANSACTION_TYPE_ID = 258;
const PRE_CREATE_DAYS = 7;
const POST_CLOSE_DAYS = 30;

function pickTransaction(transactions, smsTimestamp) {
  if (!smsTimestamp) return null;
  const ts = new Date(smsTimestamp);

  const within = transactions.filter(t => {
    if (!t.createdAt) return false;
    const windowStart = new Date(t.createdAt);
    windowStart.setDate(windowStart.getDate() - PRE_CREATE_DAYS);
    if (ts < windowStart) return false;

    if (t.completedAt) {
      const windowEnd = new Date(t.completedAt);
      windowEnd.setDate(windowEnd.getDate() + POST_CLOSE_DAYS);
      if (ts > windowEnd) return false;
    }
    return true;
  });

  if (within.length === 1) return within[0];
  return null;
}

exports.main = async (event, callback) => {
  const hubspotClient = new hubspot.Client({
    accessToken: process.env.API_KEY
  });

  const contactId = event.object.objectId;

  try {
    // -------------------------------------------------------------------
    // 1. FETCH ALL SMS COMMUNICATIONS ON THIS CONTACT
    // -------------------------------------------------------------------
    let communicationIds = [];
    let hasMore = true;
    let after = undefined;

    while (hasMore) {
      const resp = await hubspotClient.apiRequest({
        method: 'GET',
        path: `/crm/v3/objects/contacts/${contactId}/associations/communications`,
        qs: after ? { after, limit: 500 } : { limit: 500 }
      });
      const data = await resp.json();
      communicationIds.push(...(data.results?.map(r => r.id) || []));
      after = data.paging?.next?.after;
      hasMore = !!after;
    }

    if (communicationIds.length === 0) {
      callback({ outputFields: { status: 'skipped', reason: 'no_communications' } });
      return;
    }

    // Batch-read communication details (100 per batch)
    const allComms = [];
    for (let i = 0; i < communicationIds.length; i += 100) {
      const batch = communicationIds.slice(i, i + 100);
      const resp = await hubspotClient.apiRequest({
        method: 'POST',
        path: '/crm/v3/objects/communications/batch/read',
        body: {
          inputs: batch.map(id => ({ id })),
          properties: ['hs_timestamp', 'hs_communication_channel_type', 'hs_createdate']
        }
      });
      const data = await resp.json();
      allComms.push(...(data.results || []));
    }

    // Filter to SMS. An unset channel type is treated as SMS, matching v1 —
    // the integration does not always populate it.
    const smsComms = allComms.filter(c => {
      const ch = (c.properties.hs_communication_channel_type || '').toUpperCase();
      return ch === 'SMS' || ch === 'WHATSAPP' || !ch;
    });

    if (smsComms.length === 0) {
      callback({ outputFields: { status: 'skipped', reason: 'no_sms' } });
      return;
    }

    // -------------------------------------------------------------------
    // 2. FIND WHICH SMS ALREADY HAVE A TRANSACTION ASSOCIATION
    // -------------------------------------------------------------------
    const alreadyAssociated = new Set();

    for (let i = 0; i < smsComms.length; i += 100) {
      const batch = smsComms.slice(i, i + 100);
      const resp = await hubspotClient.crm.associations.batchApi.read(
        'communications',
        TRANSACTION_OBJECT_TYPE,
        { inputs: batch.map(c => ({ id: c.id })) }
      );
      for (const result of (resp.results || [])) {
        if (result.to && result.to.length > 0) {
          alreadyAssociated.add(result.from.id);
        }
      }
    }

    const unassociated = smsComms.filter(c => !alreadyAssociated.has(c.id));

    if (unassociated.length === 0) {
      callback({
        outputFields: {
          status: 'skipped',
          reason: 'all_associated',
          total_sms: smsComms.length
        }
      });
      return;
    }

    // -------------------------------------------------------------------
    // 3. FETCH ALL TRANSACTIONS ON THIS CONTACT
    // -------------------------------------------------------------------
    const txnAssocResp = await hubspotClient.crm.associations.batchApi.read(
      'contacts',
      TRANSACTION_OBJECT_TYPE,
      { inputs: [{ id: contactId }] }
    );

    const txnIds = txnAssocResp.results?.[0]?.to?.map(t => t.id) || [];

    if (txnIds.length === 0) {
      callback({
        outputFields: {
          status: 'skipped',
          reason: 'no_transactions',
          unassociated_sms: unassociated.length
        }
      });
      return;
    }

    const txnResp = await hubspotClient.apiRequest({
      method: 'POST',
      path: `/crm/v3/objects/${TRANSACTION_OBJECT_TYPE}/batch/read`,
      body: {
        inputs: txnIds.map(id => ({ id })),
        properties: [
          STATUS_PROPERTY,
          'transaction_created_timestamp',
          'hs_createdate',
          'buyer_first_paid_date'
        ]
      }
    });
    const txnData = await txnResp.json();
    // Window start is transaction_created_timestamp, falling back to
    // hs_createdate — the same precedence the pipeline uses when populating
    // hubspot_transactions.created_at, so both sides agree on the window.
    const transactions = (txnData.results || []).map(t => {
      const created = t.properties.transaction_created_timestamp
        || t.properties.hs_createdate;
      return {
        id: t.id,
        status: (t.properties[STATUS_PROPERTY] || '').toLowerCase(),
        createdAt: created ? new Date(created) : null,
        completedAt: t.properties.buyer_first_paid_date
          ? new Date(t.properties.buyer_first_paid_date) : null
      };
    });

    // -------------------------------------------------------------------
    // 4. MATCH EACH UNASSOCIATED SMS TO A TRANSACTION BY TIME WINDOW
    // -------------------------------------------------------------------
    const toAssociate = []; // { smsId, txnId }
    for (const sms of unassociated) {
      const timestamp = sms.properties.hs_timestamp || sms.properties.hs_createdate;
      const match = pickTransaction(transactions, timestamp);
      if (match) {
        toAssociate.push({ smsId: sms.id, txnId: match.id });
      }
    }

    if (toAssociate.length === 0) {
      callback({
        outputFields: {
          status: 'no_matches',
          unassociated_sms: unassociated.length,
          transactions: transactions.length
        }
      });
      return;
    }

    // -------------------------------------------------------------------
    // 5. BATCH-ASSOCIATE SMS → TRANSACTIONS
    // -------------------------------------------------------------------
    let associated = 0;
    let errors = 0;

    for (const { smsId, txnId } of toAssociate) {
      try {
        await hubspotClient.apiRequest({
          method: 'PUT',
          path: `/crm/v4/objects/communications/${smsId}/associations/${TRANSACTION_OBJECT_TYPE}/${txnId}`,
          body: [
            {
              associationCategory: SMS_TO_TRANSACTION_CATEGORY,
              associationTypeId: SMS_TO_TRANSACTION_TYPE_ID
            }
          ]
        });
        associated++;
      } catch (e) {
        console.error(`Failed to associate SMS ${smsId} → txn ${txnId}: ${e.message}`);
        errors++;
      }
    }

    console.log(`Associated ${associated}/${toAssociate.length} SMS for contact ${contactId}`);

    callback({
      outputFields: {
        status: 'success',
        total_sms: smsComms.length,
        already_associated: alreadyAssociated.size,
        newly_associated: associated,
        no_match: unassociated.length - toAssociate.length,
        errors
      }
    });

  } catch (error) {
    console.error(`Error in SMS association bridge: ${error.message}`);
    callback({
      outputFields: {
        status: 'error',
        error_message: error.message
      }
    });
  }
};
