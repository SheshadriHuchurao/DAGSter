-- Load one staged day's file into the transient staging table and derive
-- the typed columns. The live table is not touched here; the swap happens
-- only after the caller validates the staged row count.

truncate table if exists {staging_table};

copy into {staging_table} (_raw)
from @{stage_name}
files = ('{file_path}')
file_format = (type = 'JSON' strip_outer_array = true)
on_error = 'abort_statement'
force = true;

update {staging_table} set
    carrier_name = _raw:"carrierName"::varchar,
    origin_unlocode = _raw:"originUnlocode"::varchar,
    origin_city = _raw:"originCity"::varchar,
    origin_state = _raw:"originState"::varchar,
    origin_country = _raw:"originCountry"::varchar,
    destination_unlocode = _raw:"destinationUnlocode"::varchar,
    destination_city = _raw:"destinationCity"::varchar,
    destination_state = _raw:"destinationState"::varchar,
    destination_country = _raw:"destinationCountry"::varchar,
    destination_arrival_time = coalesce(
        try_to_timestamp_ntz(
            _raw:"destinationArrivalTime"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"destinationArrivalTime"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"destinationArrivalTime"::varchar, 'YYYYMMDD')
    ),
    destination_arrival_type = _raw:"destinationArrivalType"::varchar,
    destination_arrival_time_vs_original
    = try_to_decimal(_raw:"destinationArrivalTimeVsOriginal"::varchar, 38, 3),
    destination_original_eta = coalesce(
        try_to_timestamp_ntz(
            _raw:"destinationOriginalEta"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"destinationOriginalEta"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"destinationOriginalEta"::varchar, 'YYYYMMDD')
    ),
    load_port = _raw:"loadPort"::varchar,
    load_port_country = _raw:"loadPortCountry"::varchar,
    load_port_unlocode = _raw:"loadPortUnlocode"::varchar,
    discharge_port = _raw:"dischargePort"::varchar,
    discharge_port_country = _raw:"dischargePortCountry"::varchar,
    discharge_port_unlocode = _raw:"dischargePortUnlocode"::varchar,
    first_vessel_departure_time = coalesce(
        try_to_timestamp_ntz(
            _raw:"firstVesselDepartureTime"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"firstVesselDepartureTime"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(
            _raw:"firstVesselDepartureTime"::varchar, 'YYYYMMDD'
        )
    ),
    first_vessel_departure_type = _raw:"firstVesselDepartureType"::varchar,
    first_vessel_departure_time_vs_original
    = try_to_decimal(_raw:"firstVesselDepartureTimeVsOriginal"::varchar, 38, 3),
    first_vessel_previous_etd = coalesce(
        try_to_timestamp_ntz(
            _raw:"firstVesselPreviousEtd"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"firstVesselPreviousEtd"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"firstVesselPreviousEtd"::varchar, 'YYYYMMDD')
    ),
    first_vessel_original_etd = coalesce(
        try_to_timestamp_ntz(
            _raw:"firstVesselOriginalEtd"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"firstVesselOriginalEtd"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"firstVesselOriginalEtd"::varchar, 'YYYYMMDD')
    ),
    first_vessel_service = _raw:"firstVesselService"::varchar,
    first_vessel_name = _raw:"firstVesselName"::varchar,
    first_vessel_imo = _raw:"firstVesselImo"::varchar,
    last_vessel_arrival_time = coalesce(
        try_to_timestamp_ntz(
            _raw:"lastVesselArrivalTime"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"lastVesselArrivalTime"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"lastVesselArrivalTime"::varchar, 'YYYYMMDD')
    ),
    last_vessel_arrival_type = _raw:"lastVesselArrivalType"::varchar,
    last_vessel_arrival_time_vs_original
    = try_to_decimal(_raw:"lastVesselArrivalTimeVsOriginal"::varchar, 38, 3),
    last_vessel_previous_eta = coalesce(
        try_to_timestamp_ntz(
            _raw:"lastVesselPreviousEta"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"lastVesselPreviousEta"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"lastVesselPreviousEta"::varchar, 'YYYYMMDD')
    ),
    last_vessel_original_eta = coalesce(
        try_to_timestamp_ntz(
            _raw:"lastVesselOriginalEta"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"lastVesselOriginalEta"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"lastVesselOriginalEta"::varchar, 'YYYYMMDD')
    ),
    last_vessel_service = _raw:"lastVesselService"::varchar,
    last_vessel_name = _raw:"lastVesselName"::varchar,
    last_vessel_imo = _raw:"lastVesselImo"::varchar,
    last_pod_eta_updated_date = coalesce(
        try_to_timestamp_ntz(
            _raw:"lastPodEtaUpdatedDate"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"lastPodEtaUpdatedDate"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"lastPodEtaUpdatedDate"::varchar, 'YYYYMMDD')
    ),
    cntr_num = _raw:"cntrNum"::varchar,
    cntr_size_type = _raw:"cntrSizeType"::varchar,
    last_reported_location = _raw:"lastReportedLocation"::varchar,
    last_reported_date = coalesce(
        try_to_timestamp_ntz(
            _raw:"lastReportedDate"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"lastReportedDate"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"lastReportedDate"::varchar, 'YYYYMMDD')
    ),
    prev_booking_num = _raw:"prevBookingNum"::varchar,
    shipment_num = _raw:"shipmentNum"::varchar,
    bl_num = _raw:"blNum"::varchar,
    po_num = _raw:"poNum"::varchar,
    sid_num = _raw:"sidNum"::varchar,
    labels = _raw:"labels"::varchar,
    latest_note = _raw:"latestNote"::varchar,
    latest_note_user_and_date = _raw:"latestNoteUserAndDate"::varchar,
    external_references = _raw:"externalReferences"::varchar,
    cargo_description = _raw:"cargoDescription"::varchar,
    cargo_nature = _raw:"cargoNature"::varchar,
    shipper_name = _raw:"shipperName"::varchar,
    forwarder_name = _raw:"forwarderName"::varchar,
    consignee_name = _raw:"consigneeName"::varchar,
    notify_party_name = _raw:"notifyPartyName"::varchar,
    foresea_eta_at_pod = coalesce(
        try_to_timestamp_ntz(
            _raw:"foreseaEtaAtPod"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"foreseaEtaAtPod"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"foreseaEtaAtPod"::varchar, 'YYYYMMDD')
    ),
    foresea_eta_at_fnd = coalesce(
        try_to_timestamp_ntz(
            _raw:"foreseaEtaAtFnd"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"foreseaEtaAtFnd"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"foreseaEtaAtFnd"::varchar, 'YYYYMMDD')
    ),
    transship_port = _raw:"transshipPort"::varchar,
    transship_port_un_locode = _raw:"transshipPortUnLocode"::varchar,
    current_vessel_name = _raw:"currentVesselName"::varchar,
    current_vessel_imo = _raw:"currentVesselImo"::varchar,
    current_vessel_service = _raw:"currentVesselService"::varchar,
    seal_num_with_type = _raw:"sealNumWithType"::varchar,
    watch_list_mark = _raw:"watchListMark"::varchar,
    cy_cutoff = coalesce(
        try_to_timestamp_ntz(_raw:"cyCutoff"::varchar, 'YYYYMMDDHH24MISS.FF3'),
        try_to_timestamp_ntz(_raw:"cyCutoff"::varchar, 'YYYYMMDDHH24MISS'),
        try_to_timestamp_ntz(_raw:"cyCutoff"::varchar, 'YYYYMMDD')
    ),
    vgm_cutoff = coalesce(
        try_to_timestamp_ntz(_raw:"vgmCutoff"::varchar, 'YYYYMMDDHH24MISS.FF3'),
        try_to_timestamp_ntz(_raw:"vgmCutoff"::varchar, 'YYYYMMDDHH24MISS'),
        try_to_timestamp_ntz(_raw:"vgmCutoff"::varchar, 'YYYYMMDD')
    ),
    si_cutoff = coalesce(
        try_to_timestamp_ntz(_raw:"siCutoff"::varchar, 'YYYYMMDDHH24MISS.FF3'),
        try_to_timestamp_ntz(_raw:"siCutoff"::varchar, 'YYYYMMDDHH24MISS'),
        try_to_timestamp_ntz(_raw:"siCutoff"::varchar, 'YYYYMMDD')
    ),
    carrier_release = _raw:"carrierRelease"::varchar,
    customer_clearance = _raw:"customerClearance"::varchar,
    associated_booking = _raw:"associatedBooking"::varchar,
    associated_carrier_name = _raw:"associatedCarrierName"::varchar,
    issue = _raw:"issue"::varchar,
    progress = _raw:"progress"::varchar,
    progress_sequence = _raw:"progressSequence"::varchar,
    progress_segment = _raw:"progressSegment"::varchar,
    elapsed_time_at_current_progress
    = try_to_decimal(_raw:"elapsedTimeAtCurrentProgress"::varchar, 38, 3),
    status = _raw:"status"::varchar,
    total_elapsed_time
    = try_to_decimal(_raw:"totalElapsedTime"::varchar, 38, 3),
    latest_issue_detect_date = coalesce(
        try_to_timestamp_ntz(
            _raw:"latestIssueDetectDate"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"latestIssueDetectDate"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"latestIssueDetectDate"::varchar, 'YYYYMMDD')
    ),
    trackit_etp_at_fnd = coalesce(
        try_to_timestamp_ntz(
            _raw:"trackitEtpAtFnd"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"trackitEtpAtFnd"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"trackitEtpAtFnd"::varchar, 'YYYYMMDD')
    ),
    atp_at_pod = coalesce(
        try_to_timestamp_ntz(_raw:"atpAtPod"::varchar, 'YYYYMMDDHH24MISS.FF3'),
        try_to_timestamp_ntz(_raw:"atpAtPod"::varchar, 'YYYYMMDDHH24MISS'),
        try_to_timestamp_ntz(_raw:"atpAtPod"::varchar, 'YYYYMMDD')
    ),
    first_pol_etd_update_date = coalesce(
        try_to_timestamp_ntz(
            _raw:"firstPOLEtdUpdateDate"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"firstPOLEtdUpdateDate"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"firstPOLEtdUpdateDate"::varchar, 'YYYYMMDD')
    ),
    first_vsl_dsch_voy_num = _raw:"firstVslDschVoyNum"::varchar,
    first_vsl_load_voy_num = _raw:"firstVslLoadVoyNum"::varchar,
    gross_weight = try_to_double(_raw:"grossWeight"::varchar),
    oldest_issue_age = try_to_decimal(_raw:"oldestIssueAge"::varchar, 38, 3),
    rate_reference_number = _raw:"rateReferenceNumber"::varchar,
    strip_location = _raw:"stripLocation"::varchar,
    stuff_location = _raw:"stuffLocation"::varchar,
    trackit_terminal_at_fpol = _raw:"trackitTerminalAtFpol"::varchar,
    trackit_terminal_at_lpod = _raw:"trackitTerminalAtLpod"::varchar,
    bc_rate_reference_number = _raw:"bcRateReferenceNumber"::varchar,
    cargo_ready_date = coalesce(
        try_to_timestamp_ntz(
            _raw:"cargoReadyDate"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"cargoReadyDate"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"cargoReadyDate"::varchar, 'YYYYMMDD')
    ),
    est_delivery_date = coalesce(
        try_to_timestamp_ntz(
            _raw:"estDeliveryDate"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"estDeliveryDate"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"estDeliveryDate"::varchar, 'YYYYMMDD')
    ),
    ingated_strip_delivered_date = coalesce(
        try_to_timestamp_ntz(
            _raw:"ingatedStripDeliveredDate"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"ingatedStripDeliveredDate"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(
            _raw:"ingatedStripDeliveredDate"::varchar, 'YYYYMMDD'
        )
    ),
    outgated_terminal_date = coalesce(
        try_to_timestamp_ntz(
            _raw:"outgatedTerminalDate"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"outgatedTerminalDate"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"outgatedTerminalDate"::varchar, 'YYYYMMDD')
    ),
    pick_up_appt_date = coalesce(
        try_to_timestamp_ntz(
            _raw:"pickUpApptDate"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"pickUpApptDate"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"pickUpApptDate"::varchar, 'YYYYMMDD')
    ),
    status_code = _raw:"statusCode"::varchar,
    strip_incoterms = _raw:"stripIncoterms"::varchar,
    strip_location_code = _raw:"stripLocationCode"::varchar,
    strip_location_name = _raw:"stripLocationName"::varchar,
    stuff_incoterms = _raw:"stuffIncoterms"::varchar,
    stuff_location_code = _raw:"stuffLocationCode"::varchar,
    stuff_location_name = _raw:"stuffLocationName"::varchar,
    target_delivery_date = coalesce(
        try_to_timestamp_ntz(
            _raw:"targetDeliveryDate"::varchar, 'YYYYMMDDHH24MISS.FF3'
        ),
        try_to_timestamp_ntz(
            _raw:"targetDeliveryDate"::varchar, 'YYYYMMDDHH24MISS'
        ),
        try_to_timestamp_ntz(_raw:"targetDeliveryDate"::varchar, 'YYYYMMDD')
    ),
    cc_sn_shp_fm_loc = _raw:"ccSnShpFmLoc"::varchar,
    cc_sn_shp_to_loc = _raw:"ccSnShpToLoc"::varchar;
