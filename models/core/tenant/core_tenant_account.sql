{{ config(
    materialized = 'table',
    unique_key = 'id',
    indexes=[
      {'columns': ['id'], 'unique': True},
      {'columns': ['created_at'], 'type': 'btree'}
    ]
) }}

with tenant_log_status as (
    -- add new columns based on log_type
    select
        tenant_id
        , created_at
        , case when log_type in ('ACCOUNT_COMPLETED', 'ACCOUNT_VALIDATED', 'ACCOUNT_DENIED') then created_at end as completion_at
        , case when log_type in ('ACCOUNT_COMPLETED', 'ACCOUNT_VALIDATED', 'ACCOUNT_DENIED') then 1 else 0 end as completion_flag
        , case when log_type in ('ACCOUNT_VALIDATED', 'ACCOUNT_DENIED') then created_at end as operation_at
        , case when log_type = 'ACCOUNT_VALIDATED' then created_at end as validation_at
        , case when log_type = 'ACCOUNT_VALIDATED' then 1 else 0 end as validation_flag
        , case when log_type in ('ACCOUNT_VALIDATED', 'ACCOUNT_DENIED') then 1 else 0 end as operation_flag
        , case when log_type = 'ACCOUNT_COMPLETED' then 1 else 0 end as user_completion_flag
        , case when log_type = 'ZIP_DOWNLOAD' then 1 else 0 end as zip_download_flag
        , case when log_type = 'ZIP_DOWNLOAD' then created_at end as zip_download_at
        , case when log_type = 'ACCOUNT_DELETE' then created_at end as deletion_at
        , case when log_type = 'ACCOUNT_DELETE' then 1 else 0 end as deletion_flag
    from {{ ref('staging_tenant_log') }}
    where tenant_type = 'TENANT'
)

, tenant_status as (
    -- group by tenant_id and get the min/max of the new columns
    select
        tenant_id
        , MIN(created_at) as created_at
        , MIN(completion_at) as first_completion_at
        -- on considère que le tenant est complet dès qu'il a été complété, validé ou refusé au moins une fois
        -- cas des couples où l'un des deux conjoints n'a pas de log de completion
        , MAX(completion_flag) as completion_flag
        , MIN(operation_at) as first_operation_at
        , MIN(validation_at) as first_validation_at
        -- on considère que le tenant est validé dès qu'il a été validé au moins une fois
        , MAX(validation_flag) as validation_flag
        , SUM(user_completion_flag) as nb_completions
        , SUM(operation_flag) as nb_operations
        , SUM(validation_flag) as nb_validations

        , MAX(zip_download_flag) as zip_is_downloaded
        , MIN(zip_download_at) as first_zip_download_at

        , MAX(deletion_flag) as deletion_flag
        , MIN(deletion_at) as deletion_at
    from tenant_log_status
    group by
        tenant_id
)

, tenant_queue_entry as (
    -- Last entry in the operator queue before the first operation, or the latest entry
    -- for a dossier not processed yet.
    -- A COMPLETED dossier can stay out of the queue for days after submission, so the
    -- processing time starts at the queue entry, not at the completion.
    -- The backend logs QUEUE_ENTERED on every switch to TO_PROCESS since September 2026.
    -- Before that, a COMPLETED dossier entered the queue on the opt-in click
    -- (VALIDATION_REQUESTED) or on a partner link or rollback (COMPLETED_SWITCHED_TO_PROCESS).
    select
        tenant_status.tenant_id
        , COALESCE(
            MAX(tenant_log.created_at) filter (where tenant_log.log_type = 'QUEUE_ENTERED')
            , MAX(tenant_log.created_at) filter (
                where tenant_log.log_type in ('VALIDATION_REQUESTED', 'COMPLETED_SWITCHED_TO_PROCESS')
            )
        ) as queue_entry_at
    from tenant_status
    inner join {{ ref('staging_tenant_log') }} as tenant_log
        on
            tenant_status.tenant_id = tenant_log.tenant_id
            and tenant_log.tenant_type = 'TENANT'
            and tenant_log.log_type in ('QUEUE_ENTERED', 'VALIDATION_REQUESTED', 'COMPLETED_SWITCHED_TO_PROCESS')
            and tenant_log.created_at <= COALESCE(tenant_status.first_operation_at, 'infinity')
    group by
        tenant_status.tenant_id
)

, tenant_processing_start as (
    select
        tenant_status.*
        -- no queue entry log: historical behaviour, processing starts at the first completion
        , COALESCE(tenant_queue_entry.queue_entry_at, tenant_status.first_completion_at) as processing_start_at
    from tenant_status
    left join tenant_queue_entry
        on tenant_status.tenant_id = tenant_queue_entry.tenant_id
)

, tenant_status_details as (
    select
        tenant_id
        , created_at
        , first_completion_at
        , completion_flag
        , processing_start_at
        , first_operation_at
        , first_validation_at
        , validation_flag
        , nb_completions
        , nb_operations
        , nb_validations
        , zip_is_downloaded
        , first_zip_download_at
        , deletion_flag
        , deletion_at
        , CAST(EXTRACT(epoch from first_completion_at - created_at) as INTEGER) as time_to_completion
        , CAST(EXTRACT(epoch from first_operation_at - processing_start_at) as INTEGER) as time_to_operation
        , CAST(EXTRACT(epoch from first_validation_at - processing_start_at) as INTEGER) as time_to_validation
        , case when first_validation_at = first_operation_at then 1 else 0 end as validation_at_first_operation
    from tenant_processing_start
)

, tenant_partner_consent_list as (
    select distinct
        tenant_id
        , ARRAY_AGG(keycloak_client_id) over (
            partition by tenant_id
            order by access_granted_at asc
            rows between unbounded preceding and unbounded following
        ) as partner_consent_list
        , FIRST_VALUE(access_granted_at) over (
            partition by tenant_id
            order by access_granted_at asc
        ) as first_access_granted_at
        , FIRST_VALUE(keycloak_client_id) over (
            partition by tenant_id
            order by access_granted_at asc
        ) as first_partner_consent
    from {{ ref('staging_tenant_partner_consent') }} as staging_tenant_partner_consent
    left join {{ ref('staging_partner_api_client') }} as staging_partner_client
        on staging_tenant_partner_consent.partner_client_id = staging_partner_client.id
)

, tenant_user_account as (
    select
        id
        , last_login_at
        , updated_at
        , enabled
        , is_france_connected
        , acquisition_campaign
    from {{ ref('staging_user_account') }}
    where user_type = 'TENANT'
)

, tenant_account_data as (
    select
        tenant_status_details.tenant_id as id

        , staging_tenant.application_id
        , staging_tenant.tenant_type
        , COALESCE(staging_tenant.status, 'DELETED') as status
        , staging_tenant.zip_code
        , staging_tenant.honor_declaration
        , staging_tenant.beneficiary_type
        , staging_tenant.validation_requested

        , tenant_user_account.last_login_at
        , tenant_user_account.updated_at
        , tenant_user_account.enabled
        , tenant_user_account.is_france_connected
        , tenant_user_account.acquisition_campaign

        , tenant_status_details.created_at
        , tenant_status_details.first_completion_at
        , tenant_status_details.completion_flag
        , tenant_status_details.processing_start_at
        , tenant_status_details.first_operation_at
        , tenant_status_details.first_validation_at
        , tenant_status_details.validation_flag
        , tenant_status_details.deletion_flag
        , tenant_status_details.deletion_at
        , tenant_status_details.time_to_completion
        , tenant_status_details.time_to_operation
        , tenant_status_details.time_to_validation
        , tenant_status_details.validation_at_first_operation
        , tenant_status_details.nb_completions
        , tenant_status_details.nb_operations
        , tenant_status_details.nb_validations

        , tenant_status_details.zip_is_downloaded
        , tenant_status_details.first_zip_download_at

        , tenant_partner_consent_list.partner_consent_list
        , tenant_partner_consent_list.first_access_granted_at

        -- Détermine l'origine du dossier locataire:
        -- - Si une campagne d'acquisition est définie, on utilise le préfixe 'link-' suivi du nom de la campagne
        -- - Si le premier consentement partenaire a été donné dans l'heure suivant la création du compte
        --   et que ce n'est pas dfconnect-proprietaire, on utilise l'identifiant du partenaire
        -- - Sinon, on considère que c'est un dossier créé directement sur DossierFacile
        , case
            when tenant_user_account.acquisition_campaign is not null then 'link-' || tenant_user_account.acquisition_campaign
            when
                tenant_partner_consent_list.first_access_granted_at < tenant_status_details.created_at + INTERVAL '1 hour'
                and tenant_partner_consent_list.first_partner_consent <> 'dfconnect-proprietaire' then tenant_partner_consent_list.first_partner_consent
            when tenant_status_details.deletion_flag = 1 then 'deleted'
            else 'organic-dossierfacile'
        end as tenant_origin
    from tenant_status_details
    left join tenant_user_account
        on tenant_status_details.tenant_id = tenant_user_account.id
    left join {{ ref('staging_tenant') }} as staging_tenant
        on tenant_status_details.tenant_id = staging_tenant.id
    left join tenant_partner_consent_list as tenant_partner_consent_list
        on tenant_status_details.tenant_id = tenant_partner_consent_list.tenant_id
)

select
    tenant_account_data.*

    , core_application.application_type
    , core_application.application_pdf_status
    , core_application.is_opened as application_is_opened
    , core_application.is_opened_full_access as application_is_opened_full_access
    , core_application.first_opened_at as application_first_opened_at
    , core_application.is_downloaded as application_is_downloaded
    , core_application.first_downloaded_at as application_first_downloaded_at

    -- Un dossier locataire est considéré comme partagé si une des conditions suivantes est vérifiée:
    -- - le dossier de candidature associé a été ouvert au moins une fois (lien ouvert ou document filigrané téléchargé)
    -- - le dossier .pdf de candidature associé a été téléchargé au moins une fois
    -- - le dossier .zip de candidature associé a été téléchargé (avant validation) au moins une fois
    , GREATEST(core_application.is_opened, core_application.is_downloaded, tenant_account_data.zip_is_downloaded) as application_is_shared
    , LEAST(core_application.first_opened_at, core_application.first_downloaded_at, tenant_account_data.first_zip_download_at) as application_first_shared_at

    , case
        when tenant_origin like 'hybrid-%' then 'api'
        else 'dossierfacile'
    end as funnel_type
from tenant_account_data
left join {{ ref('core_application') }} as core_application
    on tenant_account_data.application_id = core_application.id
