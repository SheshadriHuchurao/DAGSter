"""Drayage container reports for BIGF, Carmel, UNIS Transportation and
four NFI lanes, one feed each, split by sender and file name."""

import dataclasses
from typing import Final

from sharkninja.vendor_email import _feeds

_ALIASES: Final = ("smarketing+drayagefiles@sharkninja.com",)
# A whole address, so only NFI's Trinium TMS can feed these three tables.
_TRINIUM: Final = "trinium@nfiindustries.com"

# Every column is text, as Fivetran declared it. dbt parses the dates.
_EVENT_COLUMNS: Final = (
    _feeds.Column("bf_"),
    _feeds.Column("terminal"),
    _feeds.Column("container_"),
    _feeds.Column("seal_"),
    _feeds.Column("eta"),
    _feeds.Column("vessel"),
    _feeds.Column("b_l_"),
    _feeds.Column("item"),
    _feeds.Column("final_dest"),
    _feeds.Column("status"),
    _feeds.Column("hot"),
    _feeds.Column("date_avail"),
    _feeds.Column("lfd"),
    _feeds.Column("term_appt_date"),
    _feeds.Column("term_appt_time"),
    _feeds.Column("p_u_from_port"),
    _feeds.Column("p_u_time"),
    _feeds.Column("del_appt"),
    _feeds.Column("load_del_date"),
    _feeds.Column("time_delivered"),
    _feeds.Column("empty_date_notified"),
    _feeds.Column("empty_time_notified"),
    _feeds.Column("per_diem_date"),
    _feeds.Column("empty_termination_date"),
    _feeds.Column("empty_termination_time"),
    _feeds.Column("comments"),
)

# Legacy columns from bad headers. The backfill needs them to lose nothing.
_NFI_ONTARIO_JUNK: Final = (
    ("_26_h_2096647", "VARCHAR"),
    ("_9_21_2026", "VARCHAR"),
    ("_9_5_2026", "VARCHAR"),
    ("_9_7_2026", "VARCHAR"),
    ("_2511533", "NUMBER(38,0)"),
    ("monday_sept_21_2026", "VARCHAR"),
    ("_9_15_2026", "VARCHAR"),
    ("ym_wonderland_031_e", "VARCHAR"),
    ("dz_302_c", "VARCHAR"),
    ("_9_6_2026", "VARCHAR"),
    ("out_gate", "VARCHAR"),
    ("hmmu_6363600", "VARCHAR"),
    ("vancouver_bc", "VARCHAR"),
    ("_17_00_00", "VARCHAR"),
    ("_12_00_00", "VARCHAR"),
    ("hdmusgnm_50114504", "VARCHAR"),
    ("dsvont", "VARCHAR"),
    ("_5_i_o_o_v_y_o_o_o_o_4_s_u_j_o_", "VARCHAR"),
    ("_ybo", "VARCHAR"),
    ("_e_w_", "VARCHAR"),
    (
        (
            "_uo_uo_i_iyy_c_y_yya_ay_moc_uy_i_u_i_y_uy_oey_fi_ue_o_o_u_ey_yyaa_c_o"
            "e_a_u_uo_iu_yau_y_hy_yio_u_k_y_y_c_ao_4_vu_yo_e_a_iy_a_y_a_iyoy_u_e_a"
            "_a_i_w_u_i_xun_ie_y_e_u_4_uo_y_uaoy_y_y_i_it_n_n_e_2_ul_ulnm_e_ic_e_i"
            "_iu_og_of_k_y_lu_u"
        ),
        "VARCHAR",
    ),
    (
        (
            "b_eaa_2_v_t_b_eea_vi_as_w_i_y_b_ozhiuu_y_u_y_b_o_i_yki_yoi_a_1_yw_oej"
            "_y_3_y_ag_45_ii_e_ob_oi_a_y"
        ),
        "VARCHAR",
    ),
    ("nm_e_6_e_e_eyu_w_n_zx_1_", "VARCHAR"),
    (
        (
            "u_b_e_4_vt_z_x_b_t_o_t_o_3_1_c_g_1_dw_p_b_h_ag_t_z_1_y_j_2_bh_r_iz_g_"
            "gr_3_b_f_y_jz_4_s_e_w_d_z_w_q_p_l_"
        ),
        "VARCHAR",
    ),
    (
        (
            "_1_k_r_r_ah_r_tbj_m_d_s_y_2_lq_y_t_p_v_c_ab_b_v_u_y_w_w_l_d_br_rh_h_r"
            "_1_g_u_2_w_d_r_qawf_1_j_"
        ),
        "VARCHAR",
    ),
    ("_u", "VARCHAR"),
    ("_hngi_aa_cde_3_lq", "VARCHAR"),
    (
        (
            "_y_iyo_i_v_y_ao_ou_y_uio_n_y_ca_ye_ya_uu_coou_euoyy_aii_yoco_c_yy_m_u"
            "o_u_o_yu_an_u_e_n_oay_yoah_you_ek_ogeyu_uu_i_o_uec_l_f_yu_y_a_ei_05"
        ),
        "VARCHAR",
    ),
    (
        "_jrs_zu_v_ayu_t_hia_3_3_wn_h_m_uoi_m_9_wna_w_eqn_ua_9_u_u_7_o_h_r_h",
        "VARCHAR",
    ),
    (
        "_v_7_v_w_w_m_t_y_yv_j_l_d_br_rh_h_2_e_i_f_g_2_s_t_t_v_ab_w_w_",
        "VARCHAR",
    ),
)

BIGF: Final = _feeds.Feed(
    feed_id="drayage_bigf",
    vendor="BIGF Transport",
    description="drayage report",
    aliases=_ALIASES,
    senders=("noreply@bigftransportllc.com",),
    attachment_globs=("bigf_daily_report_*_evt.csv",),
    file_format="csv",
    columns=_EVENT_COLUMNS,
    # About every two hours in its working day: p99 gap 10.1 h, at most
    # 14.0 h overnight, over 38 days.
    max_hours_stale=18,
    cadence="about every two hours, every day",
    identity_column="final_dest",
)

CARMEL: Final = _feeds.Feed(
    feed_id="drayage_carmel",
    vendor="Carmel",
    description="drayage report",
    aliases=(),
    # The sender is the only gate of a sender-routed feed.
    senders=("ccsadmin@compcareservices.com",),
    attachment_globs=("sharkninjacarmel*.csv",),
    file_format="csv",
    columns=_EVENT_COLUMNS,
    # Ten times a day, every day: p99 gap 6.0 h over 38 days.
    max_hours_stale=8,
    cadence="about every two hours, every day",
    identity_column="final_dest",
)

CF: Final = _feeds.Feed(
    feed_id="drayage_cf",
    vendor="NFI (CF/FS)",
    description="drayage report",
    aliases=_ALIASES,
    senders=(_TRINIUM,),
    attachment_globs=("sn_pm_daily_report_*_evt.csv",),
    file_format="csv",
    columns=_EVENT_COLUMNS,
    # Every two hours, every day: p99 gap 2.3 h over 38 days.
    max_hours_stale=8,
    cadence="every two hours, every day",
    # Every carrier's report has these columns. Their final destinations
    # never overlap, so a renamed file still finds its table.
    identity_column="final_dest",
)

NFI_CMI: Final = _feeds.Feed(
    feed_id="drayage_nfi_cmi",
    vendor="NFI CMI",
    description="drayage report",
    aliases=_ALIASES,
    senders=(_TRINIUM,),
    attachment_globs=("sn1183dailyreport_*_evt.csv",),
    file_format="csv",
    # History holds the old `F/S#` header, so the column stays optional.
    columns=(
        *_EVENT_COLUMNS,
        _feeds.Column("f_s_", "VARCHAR", optional=True),
    ),
    # Every two hours, every day: p99 gap 2.4 h over 38 days.
    max_hours_stale=8,
    cadence="every two hours, every day",
    identity_column="final_dest",
)

NFI_NEWARK: Final = _feeds.Feed(
    feed_id="drayage_nfi_newark",
    vendor="NFI Newark",
    description="drayage report",
    aliases=_ALIASES,
    senders=(_TRINIUM,),
    attachment_globs=("sn_1202_daily_report_*_evt.csv",),
    file_format="csv",
    columns=_EVENT_COLUMNS,
    # Every two hours, every day: p99 gap 2.4 h over 38 days.
    max_hours_stale=8,
    cadence="every two hours, every day",
    identity_column="final_dest",
)

UNIS_TRANSPORTATION: Final = _feeds.Feed(
    feed_id="drayage_unis_transportation",
    vendor="UNIS Transportation",
    description="drayage report",
    aliases=_ALIASES,
    # A whole address, so only UNIS's WMS can feed the table.
    senders=("no-reply@item.com",),
    attachment_globs=(
        "unis_drayage_*_unis_transportation.csv",
        "unis_drayage_*_unistransportation.csv",
    ),
    file_format="csv",
    columns=_EVENT_COLUMNS,
    # About every two hours, every day: p99 gap 3.8 h over 38 days.
    max_hours_stale=8,
    cadence="about every two hours, every day",
    identity_column="final_dest",
)

NFI_ONTARIO: Final = _feeds.Feed(
    feed_id="drayage_nfi_ontario",
    vendor="NFI Ontario",
    description="drayage report",
    aliases=_ALIASES,
    # The NFI Ontario staff who send it. Anyone else is quarantined.
    senders=(
        "antonio.carlosbula@nfiindustries.com",
        "anthony.villar@nfiindustries.com",
    ),
    attachment_globs=("sn daily report *_*.csv",),
    file_format="csv",
    # `BF#` is NFI's numeric booking number here. Fivetran typed it NUMBER.
    columns=(
        *(
            (
                dataclasses.replace(column, sql_type="NUMBER(38,0)")
                if column.name == "bf_"
                else column
            )
            for column in _EVENT_COLUMNS
        ),
        *(
            _feeds.Column(
                name,
                sql_type,
                optional=True,
                comment="JUNK: data-as-header",
            )
            for name, sql_type in _NFI_ONTARIO_JUNK
        ),
    ),
    # By hand, about twice each weekday. The p99 gap is 91 h. 144 h covers
    # a holiday weekend.
    max_hours_stale=144,
    cadence="about twice each weekday, by hand",
    header_row=1,
    # Proofs of delivery that staff attach, such as `TLLU4553058 POD.pdf`.
    ignored_globs=("* pod.pdf",),
)

FEEDS: Final = (
    BIGF,
    CARMEL,
    CF,
    NFI_CMI,
    NFI_NEWARK,
    UNIS_TRANSPORTATION,
    NFI_ONTARIO,
)
