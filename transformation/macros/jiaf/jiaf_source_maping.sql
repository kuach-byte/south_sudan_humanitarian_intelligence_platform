
{% macro jiaf_source_mapping() %}

    {% set mapping = {

        'admin1_name': {
            '2025': 'admin_1',
            '2026': 'admin_1'
        },

        'admin1_pcode': {
            '2025': 'admin_1_p_code',
            '2026': 'admin_1_p_code'
        },

        'admin2_name': {
            '2025': 'admin_2',
            '2026': 'admin_2'
        },

        'admin2_pcode': {
            '2025': 'Admin 2 P-Code',
            '2026': 'Admin 2 P-Code'
        },

        'admin3_name': {
            '2025': None,
            '2026': 'Admin 3'
        },

        'admin3_pcode': {
            '2025': None,
            '2026': 'Admin 3 P-Code'
        },

        'population_group': {
            '2025': 'Population Group',
            '2026': 'Population Group'
        },

        'affected_population': {
            '2025': 'Affected Population',
            '2026': None
        },

        'affected_population_projection': {
            '2025': None,
            '2026': 'Affected population projection 2026'
        },

        'preliminary_pin': {
            '2025': 'Preliminary PiN',
            '2026': 'Preliminary PiN'
        },

        'final_pin': {
            '2025': 'Final PiN',
            '2026': 'Final PiN'
        },

        'pocket_of_need': {
            '2025': None,
            '2026': 'Pocket of need'
        },

        'severity': {
            '2025': None,
            '2026': 'Severity'
        },

        'evidence_comments': {
            '2025': None,
            '2026': 'Evidence & Comments'
        },

        'pin_cccm': {
            '2025': 'CCCM',
            '2026': 'CCCM'
        },

        'pin_education': {
            '2025': 'Education',
            '2026': 'Education'
        },

        'pin_nutrition': {
            '2025': 'Nutrition',
            '2026': 'Nutrition'
        },

        'pin_food_security': {
            '2025': 'Food Security',
            '2026': 'Food Security'
        },

        'pin_health': {
            '2025': 'Health',
            '2026': 'Health'
        },

        'pin_overarching_protection': {
            '2025': 'Overarching Protection',
            '2026': 'Overarching Protection'
        },

        'pin_shelter': {
            '2025': 'Shelter',
            '2026': 'Shelter'
        },

        'pin_wash': {
            '2025': 'WASH',
            '2026': 'WASH'
        },

        'pin_cp': {
            '2025': 'CP',
            '2026': None
        },

        'pin_gbv': {
            '2025': 'GBV',
            '2026': None
        },

        'pin_mine_action': {
            '2025': 'Mine Action',
            '2026': None
        },

        'pin_hlp': {
            '2025': 'HLP',
            '2026': None
        },

        'pin_gp': {
            '2025': 'GP',
            '2026': None
        }

    } %}

    {{ return(mapping) }}

{% endmacro %}
